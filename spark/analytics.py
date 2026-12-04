
import os

from pymongo import MongoClient
from pyspark.sql import functions as F
from pyspark.sql.window import Window


MONGO_URI = os.environ["MONGO_URI"]
MONGO_DATABASE = "smart_parking"


def save_to_mongo(df, collection_name, mode="overwrite"):
    if not df.isEmpty():
        (
            df.write
            .format("mongodb")
            .mode(mode)
            .option("connection.uri", MONGO_URI)
            .option("database", MONGO_DATABASE)
            .option("collection", collection_name)
            .save()
        )


def read_from_mongo(spark, collection_name):
    return (
        spark.read
        .format("mongodb")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DATABASE)
        .option("collection", collection_name)
        .load()
    )


def clean_batch(batch_df):
    return (
        batch_df
        .select(
            "Timestamp",
            "Parking_Spot_ID",
            "Parking_Lot_Section",
            "Occupancy_Status",
            "Parking_Duration",
            "Entry_Time",
            "Exit_Time"
        )
        .withColumn("Timestamp", F.to_timestamp("Timestamp"))
        .withColumn(
            "Parking_Spot_ID",
            F.col("Parking_Spot_ID").cast("integer")
        )
        .withColumn(
            "Parking_Lot_Section",
            F.trim(F.col("Parking_Lot_Section"))
        )
        .withColumn(
            "Occupancy_Status",
            F.lower(F.trim(F.col("Occupancy_Status")))
        )
        .withColumn(
            "Parking_Duration",
            F.col("Parking_Duration").cast("double")
        )
        .withColumn(
            "Entry_Time",
            F.col("Entry_Time").cast("integer")
        )
        .withColumn(
            "Exit_Time",
            F.col("Exit_Time").cast("integer")
        )
        .filter(
            F.col("Timestamp").isNotNull()
            & F.col("Parking_Spot_ID").isNotNull()
            & F.col("Parking_Lot_Section").isNotNull()
            & (F.col("Parking_Lot_Section") != "")
        )
        .dropDuplicates()
    )


def analyze_parking(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    cleaned_df = clean_batch(batch_df)

    if cleaned_df.isEmpty():
        return

    spark = batch_df.sparkSession

    key_cols = [
        "Timestamp",
        "Parking_Lot_Section",
        "Parking_Spot_ID",
        "Occupancy_Status"
    ]

    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    try:
        client.admin.command("ping")

        collection_exists = (
            "parking_status"
            in client[MONGO_DATABASE].list_collection_names()
        )

    finally:
        client.close()

    if collection_exists:

        existing_keys = (
            read_from_mongo(spark, "parking_status")
            .select(*key_cols)
            .dropDuplicates()
        )

        new_rows = cleaned_df.join(
            existing_keys,
            key_cols,
            "left_anti"
        )

    else:
        new_rows = cleaned_df

    if not new_rows.isEmpty():
        save_to_mongo(
            new_rows,
            "parking_status",
            "append"
        )

    history_df = read_from_mongo(
        spark,
        "parking_status"
    )

    if "_id" in history_df.columns:
        history_df = history_df.drop("_id")

    history_df = history_df.dropDuplicates().cache()

    try:
        run_analytics(history_df)

    finally:
        history_df.unpersist()

    print(f"Batch {batch_id} analytics completed.")


def run_analytics(history_df):

    valid_history = history_df.filter(
        F.col("Occupancy_Status").isin("occupied", "vacant")
    )

    occupied_history = valid_history.filter(
        F.col("Occupancy_Status") == "occupied"
    )

    latest_times = (
        history_df
        .groupBy(
            "Parking_Lot_Section",
            "Parking_Spot_ID"
        )
        .agg(
            F.max("Timestamp").alias("Latest_Timestamp")
        )
    )

    latest_records = (
        history_df.alias("h")
        .join(
            latest_times.alias("l"),
            (
                (
                    F.col("h.Parking_Lot_Section")
                    == F.col("l.Parking_Lot_Section")
                )
                & (
                    F.col("h.Parking_Spot_ID")
                    == F.col("l.Parking_Spot_ID")
                )
                & (
                    F.col("h.Timestamp")
                    == F.col("l.Latest_Timestamp")
                )
            ),
            "inner"
        )
        .select(
            F.col("h.Parking_Lot_Section").alias(
                "Parking_Lot_Section"
            ),
            F.col("h.Parking_Spot_ID").alias(
                "Parking_Spot_ID"
            ),
            F.col("h.Occupancy_Status").alias(
                "Occupancy_Status"
            )
        )
    )

    latest_status = (
        latest_records
        .groupBy(
            "Parking_Lot_Section",
            "Parking_Spot_ID"
        )
        .agg(
            F.countDistinct(
                F.coalesce(
                    F.col("Occupancy_Status"),
                    F.lit("__null_status__")
                )
            ).alias("Status_Count"),

            F.first(
                "Occupancy_Status",
                ignorenulls=True
            ).alias("Latest_Status")
        )
        .withColumn(
            "Occupancy_Status",
            F.when(
                F.col("Status_Count") > 1,
                "conflict"
            ).otherwise(
                F.coalesce(
                    F.col("Latest_Status"),
                    F.lit("unknown")
                )
            )
        )
        .drop(
            "Status_Count",
            "Latest_Status"
        )
    )

    parking_summary = (
        latest_status
        .groupBy()
        .agg(
            F.count("*").alias("Observed_Spots"),

            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "occupied",
                    1
                ).otherwise(0)
            ).alias("Occupied_Spots"),

            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "vacant",
                    1
                ).otherwise(0)
            ).alias("Vacant_Spots"),

            F.sum(
                F.when(
                    ~F.col("Occupancy_Status").isin(
                        "occupied",
                        "vacant"
                    ),
                    1
                ).otherwise(0)
            ).alias("Unknown_Status_Spots")
        )
        .withColumn(
            "Known_Status_Spots",
            F.col("Occupied_Spots") + F.col("Vacant_Spots")
        )
        .withColumn(
            "Occupancy_Pct",
            F.when(
                F.col("Known_Status_Spots") > 0,
                F.round(
                    F.col("Occupied_Spots")
                    / F.col("Known_Status_Spots") * 100,
                    2
                )
            )
        )
        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )
    )

    save_to_mongo(
        parking_summary,
        "parking_analytics"
    )

    peak_hours = (
        occupied_history
        .withColumn(
            "Date",
            F.to_date("Timestamp")
        )
        .withColumn(
            "Hour",
            F.hour("Timestamp")
        )
        .groupBy(
            "Date",
            "Hour"
        )
        .agg(
            F.countDistinct(
                "Parking_Lot_Section",
                "Parking_Spot_ID"
            ).alias("Occupied_Spot_Readings")
        )
        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )
    )

    save_to_mongo(
        peak_hours,
        "peak_hours_analytics"
    )

    section_summary = (
        valid_history
        .groupBy("Parking_Lot_Section")
        .agg(
            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "occupied",
                    1
                ).otherwise(0)
            ).alias("Occupied_Readings"),

            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "vacant",
                    1
                ).otherwise(0)
            ).alias("Vacant_Readings"),

            F.avg(
                F.when(
                    F.col("Occupancy_Status") == "occupied",
                    F.col("Parking_Duration")
                )
            ).alias("Avg_Duration"),

            F.expr(
                "percentile_approx("
                "CASE WHEN Occupancy_Status = 'occupied' "
                "THEN Parking_Duration END, 0.5)"
            ).alias("Median_Duration")
        )
        .withColumn(
            "Total_Readings",
            F.col("Occupied_Readings")
            + F.col("Vacant_Readings")
        )
        .withColumn(
            "Occupancy_Reading_Pct",
            F.round(
                F.col("Occupied_Readings")
                / F.col("Total_Readings") * 100,
                2
            )
        )
        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )
    )

    section_window = Window.orderBy(
        F.col("Occupancy_Reading_Pct").asc()
    )

    section_summary = section_summary.withColumn(
    "Rare_Usage_Rank",
    F.dense_rank().over(section_window)
)

    save_to_mongo(
        section_summary,
        "section_analytics"
    )

    valid_sessions = (
        occupied_history
        .filter(
            F.col("Entry_Time").between(0, 23)
            & F.col("Exit_Time").between(0, 23)
            & F.col("Parking_Duration").isNotNull()
            & F.col("Timestamp").isNotNull()
        )
        .withColumn(
            "Session_Date",
            F.to_date("Timestamp")
        )
        .dropDuplicates([
            "Session_Date",
            "Parking_Lot_Section",
            "Parking_Spot_ID",
            "Entry_Time",
            "Exit_Time",
            "Parking_Duration"
        ])
    )

    entry_records = (
        valid_sessions
        .groupBy(
            F.col("Entry_Time").alias("Hour")
        )
        .agg(
            F.count("*").alias("Entry_Records")
        )
    )

    exit_records = (
        valid_sessions
        .groupBy(
            F.col("Exit_Time").alias("Hour")
        )
        .agg(
            F.count("*").alias("Exit_Records")
        )
    )

    traffic_summary = (
        entry_records
        .join(
            exit_records,
            "Hour",
            "full"
        )
        .fillna(
            0,
            subset=[
                "Entry_Records",
                "Exit_Records"
            ]
        )
        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )
        .orderBy("Hour")
    )

    save_to_mongo(
        traffic_summary,
        "traffic_analytics"
    )



















# import os

# from pymongo import MongoClient
# from pyspark.sql import functions as F
# from pyspark.sql.window import Window


# MONGO_URI = os.environ["MONGO_URI"]
# MONGO_DATABASE = "smart_parking"


# def save_to_mongo(df, collection_name, mode="overwrite"):
#     if not df.isEmpty():
#         (
#             df.write
#             .format("mongodb")
#             .mode(mode)
#             .option("connection.uri", MONGO_URI)
#             .option("database", MONGO_DATABASE)
#             .option("collection", collection_name)
#             .save()
#         )


# def read_from_mongo(spark, collection_name):
#     return (
#         spark.read
#         .format("mongodb")
#         .option("connection.uri", MONGO_URI)
#         .option("database", MONGO_DATABASE)
#         .option("collection", collection_name)
#         .load()
#     )


# def clean_batch(batch_df):
#     return (
#         batch_df
#         .select(
#             "Timestamp",
#             "Parking_Spot_ID",
#             "Parking_Lot_Section",
#             "Occupancy_Status",
#             "Parking_Duration",
#             "Entry_Time",
#             "Exit_Time"
#         )
#         .withColumn("Timestamp", F.to_timestamp("Timestamp"))
#         .withColumn(
#             "Parking_Spot_ID",
#             F.col("Parking_Spot_ID").cast("integer")
#         )
#         .withColumn(
#             "Parking_Lot_Section",
#             F.trim(F.col("Parking_Lot_Section"))
#         )
#         .withColumn(
#             "Occupancy_Status",
#             F.lower(F.trim(F.col("Occupancy_Status")))
#         )
#         .withColumn(
#             "Parking_Duration",
#             F.col("Parking_Duration").cast("double")
#         )
#         .withColumn(
#             "Entry_Time",
#             F.col("Entry_Time").cast("integer")
#         )
#         .withColumn(
#             "Exit_Time",
#             F.col("Exit_Time").cast("integer")
#         )
#         .filter(
#             F.col("Timestamp").isNotNull()
#             & F.col("Parking_Spot_ID").isNotNull()
#             & F.col("Parking_Lot_Section").isNotNull()
#             & (F.col("Parking_Lot_Section") != "")
#         )
#         .dropDuplicates()
#     )


# def analyze_parking(batch_df, batch_id):

#     if batch_df.isEmpty():
#         return

#     cleaned_df = clean_batch(batch_df)

#     if cleaned_df.isEmpty():
#         return

#     spark = batch_df.sparkSession

#     key_cols = [
#         "Timestamp",
#         "Parking_Lot_Section",
#         "Parking_Spot_ID"
#     ]

#     client = MongoClient(
#         MONGO_URI,
#         serverSelectionTimeoutMS=5000
#     )

#     try:
#         client.admin.command("ping")

#         collection_exists = (
#             "parking_status"
#             in client[MONGO_DATABASE].list_collection_names()
#         )

#     finally:
#         client.close()

#     if collection_exists:

#         existing_keys = (
#             read_from_mongo(spark, "parking_status")
#             .select(*key_cols)
#             .dropDuplicates()
#         )

#         new_rows = cleaned_df.join(
#             existing_keys,
#             key_cols,
#             "left_anti"
#         )

#     else:
#         new_rows = cleaned_df

#     if not new_rows.isEmpty():
#         save_to_mongo(
#             new_rows,
#             "parking_status",
#             "append"
#         )

#     history_df = read_from_mongo(
#         spark,
#         "parking_status"
#     )

#     if "_id" in history_df.columns:
#         history_df = history_df.drop("_id")

#     history_df = history_df.dropDuplicates().cache()

#     try:
#         run_analytics(history_df)

#     finally:
#         history_df.unpersist()

#     print(f"Batch {batch_id} analytics completed.")


# def run_analytics(history_df):

#     valid_history = history_df.filter(
#         F.col("Occupancy_Status").isin("occupied", "vacant")
#     )

#     occupied_history = valid_history.filter(
#         F.col("Occupancy_Status") == "occupied"
#     )

#     # Latest status for every parking spot

#     latest_times = (
#         history_df
#         .groupBy(
#             "Parking_Lot_Section",
#             "Parking_Spot_ID"
#         )
#         .agg(
#             F.max("Timestamp").alias("Latest_Timestamp")
#         )
#     )

#     latest_records = (
#         history_df.alias("h")
#         .join(
#             latest_times.alias("l"),
#             (
#                 (
#                     F.col("h.Parking_Lot_Section")
#                     == F.col("l.Parking_Lot_Section")
#                 )
#                 & (
#                     F.col("h.Parking_Spot_ID")
#                     == F.col("l.Parking_Spot_ID")
#                 )
#                 & (
#                     F.col("h.Timestamp")
#                     == F.col("l.Latest_Timestamp")
#                 )
#             ),
#             "inner"
#         )
#         .select(
#             F.col("h.Parking_Lot_Section").alias(
#                 "Parking_Lot_Section"
#             ),
#             F.col("h.Parking_Spot_ID").alias(
#                 "Parking_Spot_ID"
#             ),
#             F.col("h.Occupancy_Status").alias(
#                 "Occupancy_Status"
#             )
#         )
#     )

#     latest_status = (
#         latest_records
#         .groupBy(
#             "Parking_Lot_Section",
#             "Parking_Spot_ID"
#         )
#         .agg(
#             F.countDistinct(
#                 F.coalesce(
#                     F.col("Occupancy_Status"),
#                     F.lit("__null_status__")
#                 )
#             ).alias("Status_Count"),

#             F.first(
#                 "Occupancy_Status",
#                 ignorenulls=True
#             ).alias("Latest_Status")
#         )
#         .withColumn(
#             "Occupancy_Status",
#             F.when(
#                 F.col("Status_Count") > 1,
#                 "conflict"
#             ).otherwise(
#                 F.coalesce(
#                     F.col("Latest_Status"),
#                     F.lit("unknown")
#                 )
#             )
#         )
#         .drop(
#             "Status_Count",
#             "Latest_Status"
#         )
#     )

#     # Overall parking status

#     parking_summary = (
#         latest_status
#         .groupBy()
#         .agg(
#             F.count("*").alias("Observed_Spots"),

#             F.sum(
#                 F.when(
#                     F.col("Occupancy_Status") == "occupied",
#                     1
#                 ).otherwise(0)
#             ).alias("Occupied_Spots"),

#             F.sum(
#                 F.when(
#                     F.col("Occupancy_Status") == "vacant",
#                     1
#                 ).otherwise(0)
#             ).alias("Vacant_Spots"),

#             F.sum(
#                 F.when(
#                     ~F.col("Occupancy_Status").isin(
#                         "occupied",
#                         "vacant"
#                     ),
#                     1
#                 ).otherwise(0)
#             ).alias("Unknown_Status_Spots")
#         )
#         .withColumn(
#             "Known_Status_Spots",
#             F.col("Occupied_Spots") + F.col("Vacant_Spots")
#         )
#         .withColumn(
#             "Occupancy_Pct",
#             F.when(
#                 F.col("Known_Status_Spots") > 0,
#                 F.round(
#                     F.col("Occupied_Spots")
#                     / F.col("Known_Status_Spots") * 100,
#                     2
#                 )
#             )
#         )
#         .withColumn(
#             "Updated_At",
#             F.current_timestamp()
#         )
#     )

#     save_to_mongo(
#         parking_summary,
#         "parking_analytics"
#     )

#     # Peak parking hours

#     peak_hours = (
#         occupied_history
#         .withColumn(
#             "Date",
#             F.to_date("Timestamp")
#         )
#         .withColumn(
#             "Hour",
#             F.hour("Timestamp")
#         )
#         .groupBy(
#             "Date",
#             "Hour"
#         )
#         .agg(
#             F.countDistinct(
#                 "Parking_Lot_Section",
#                 "Parking_Spot_ID"
#             ).alias("Occupied_Spot_Readings")
#         )
#         .withColumn(
#             "Updated_At",
#             F.current_timestamp()
#         )
#     )

#     save_to_mongo(
#         peak_hours,
#         "peak_hours_analytics"
#     )

#     # Parking section analytics

#     section_summary = (
#         valid_history
#         .groupBy("Parking_Lot_Section")
#         .agg(
#             F.sum(
#                 F.when(
#                     F.col("Occupancy_Status") == "occupied",
#                     1
#                 ).otherwise(0)
#             ).alias("Occupied_Readings"),

#             F.sum(
#                 F.when(
#                     F.col("Occupancy_Status") == "vacant",
#                     1
#                 ).otherwise(0)
#             ).alias("Vacant_Readings"),

#             F.avg(
#                 F.when(
#                     F.col("Occupancy_Status") == "occupied",
#                     F.col("Parking_Duration")
#                 )
#             ).alias("Avg_Duration"),

#             F.expr(
#                 "percentile_approx("
#                 "CASE WHEN Occupancy_Status = 'occupied' "
#                 "THEN Parking_Duration END, 0.5)"
#             ).alias("Median_Duration")
#         )
#         .withColumn(
#             "Total_Readings",
#             F.col("Occupied_Readings")
#             + F.col("Vacant_Readings")
#         )
#         .withColumn(
#             "Occupancy_Reading_Pct",
#             F.round(
#                 F.col("Occupied_Readings")
#                 / F.col("Total_Readings") * 100,
#                 2
#             )
#         )
#         .withColumn(
#             "Updated_At",
#             F.current_timestamp()
#         )
#     )

#     section_window = Window.orderBy(
#         F.col("Occupancy_Reading_Pct").asc()
#     )

#     section_summary = section_summary.withColumn(
#         "Rare_Usage_Rank",
#         F.dense_rank().over(section_window)
#     )

#     save_to_mongo(
#         section_summary,
#         "section_analytics"
#     )

#     # Entry records grouped by hour

#     entry_records = (
#         occupied_history
#         .filter(
#             F.col("Entry_Time").between(0, 23)
#         )
#         .groupBy(
#             F.col("Entry_Time").alias("Hour")
#         )
#         .agg(
#             F.countDistinct(
#                 "Parking_Lot_Section",
#                 "Parking_Spot_ID",
#                 F.to_date("Timestamp")
#             ).alias("Entry_Records")
#         )
#     )

#     # Exit records grouped by hour

#     exit_records = (
#         occupied_history
#         .filter(
#             F.col("Exit_Time").between(0, 23)
#         )
#         .groupBy(
#             F.col("Exit_Time").alias("Hour")
#         )
#         .agg(
#             F.countDistinct(
#                 "Parking_Lot_Section",
#                 "Parking_Spot_ID",
#                 F.to_date("Timestamp")
#             ).alias("Exit_Records")
#         )
#     )

#     traffic_summary = (
#         entry_records
#         .join(
#             exit_records,
#             "Hour",
#             "full"
#         )
#         .fillna(
#             0,
#             subset=[
#                 "Entry_Records",
#                 "Exit_Records"
#             ]
#         )
#         .withColumn(
#             "Updated_At",
#             F.current_timestamp()
#         )
#         .orderBy("Hour")
#     )

#     save_to_mongo(
#         traffic_summary,
#         "traffic_analytics"
#     )
