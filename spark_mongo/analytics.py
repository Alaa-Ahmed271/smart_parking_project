
import os

from pymongo import MongoClient

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pyspark.sql.types import (
    StructType,
    StructField,
    TimestampType,
    IntegerType,
    StringType,
    DoubleType
)



# 1. MongoDB Configuration


MONGO_URI = os.environ["MONGO_URI"]

MONGO_DATABASE = os.getenv(
    "MONGO_DATABASE",
    "smart_parking"
)


# MongoDB schema.

PARKING_STATUS_SCHEMA = StructType([
    StructField("Timestamp", TimestampType(), True),
    StructField("Parking_Spot_ID", IntegerType(), True),
    StructField("Parking_Lot_Section", StringType(), True),
    StructField("Occupancy_Status", StringType(), True),
    StructField("Parking_Duration", DoubleType(), True),
    StructField("Entry_Time", IntegerType(), True),
    StructField("Exit_Time", IntegerType(), True)
])






def has_rows(df):
    return len(df.take(1)) > 0


def save_to_mongo(df, collection_name, mode="overwrite"):
    """
    Write a Spark DataFrame to a MongoDB collection.
    """

    if has_rows(df):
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
    """
    Read a MongoDB collection using Spark.
    """

    reader = (
        spark.read
        .format("mongodb")
        .option("connection.uri", MONGO_URI)
        .option("database", MONGO_DATABASE)
        .option("collection", collection_name)
    )

    if collection_name == "parking_status":
        reader = reader.schema(PARKING_STATUS_SCHEMA)

    return reader.load()


def collection_exists(collection_name):
    """
    Check whether a MongoDB collection exists.
    """

    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )

    try:
        client.admin.command("ping")

        return (
            collection_name
            in client[MONGO_DATABASE].list_collection_names()
        )

    finally:
        client.close()



def clean_batch(batch_df):
   

    required = [
        "Timestamp",
        "Parking_Spot_ID",
        "Parking_Lot_Section",
        "Occupancy_Status",
        "Parking_Duration",
        "Entry_Time",
        "Exit_Time"
    ]

    df = batch_df.select(*required)

    cleaned_df = (
        df

        .withColumn(
            "Timestamp",
            F.to_timestamp("Timestamp")
        )

        .withColumn(
            "Parking_Spot_ID",
            F.col("Parking_Spot_ID").cast("int")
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
            F.col("Entry_Time").cast("int")
        )

        .withColumn(
            "Exit_Time",
            F.col("Exit_Time").cast("int")
        )

        .filter(
            F.col("Timestamp").isNotNull()
            & F.col("Parking_Spot_ID").isNotNull()
            & F.col("Parking_Lot_Section").isNotNull()
            & (F.col("Parking_Lot_Section") != "")
            & F.col("Occupancy_Status").isin(
                "occupied",
                "vacant"
            )
        )

        .dropDuplicates()
    )

    return cleaned_df


# 4. Avoid Duplicate Events


def append_new_events(spark, cleaned_df):
    

    key_cols = [
        "Timestamp",
        "Parking_Spot_ID",
        "Parking_Lot_Section",
        "Occupancy_Status",
        "Parking_Duration",
        "Entry_Time",
        "Exit_Time"
    ]

    if collection_exists("parking_status"):

        existing = read_from_mongo(
            spark,
            "parking_status"
        )

        existing_keys = (
            existing
            .select(*key_cols)
            .dropDuplicates()
        )

        new_events = cleaned_df.join(
            existing_keys,
            key_cols,
            "left_anti"
        )

    else:
        new_events = cleaned_df

    save_to_mongo(
        new_events,
        "parking_status",
        mode="append"
    )


# 5. Latest Reading Per Spot Per Hour


def latest_spot_reading_per_hour(history_df):
    """
    Keep the latest status for each parking spot
    within each date/hour bucket.
    """

    hourly = (
        history_df

        .withColumn(
            "Date",
            F.to_date("Timestamp")
        )

        .withColumn(
            "Hour",
            F.hour("Timestamp")
        )
    )

    w = Window.partitionBy(
        "Date",
        "Hour",
        "Parking_Lot_Section",
        "Parking_Spot_ID"
    ).orderBy(
        F.col("Timestamp").desc()
    )

    return (
        hourly

        .withColumn(
            "_rn",
            F.row_number().over(w)
        )

        .filter(
            F.col("_rn") == 1
        )

        .drop("_rn")
    )


# 6. Analytics Calculations


def run_analytics(history_df):

    valid_history = history_df.filter(
        F.col("Occupancy_Status").isin(
            "occupied",
            "vacant"
        )
    )

    hourly_spots = latest_spot_reading_per_hour(
        valid_history
    )


    # Analytics 1: parking_analytics
  

    parking_analytics = (
        hourly_spots

        .groupBy(
            "Date",
            "Hour"
        )

        .agg(

            F.countDistinct(
                F.struct(
                    "Parking_Lot_Section",
                    "Parking_Spot_ID"
                )
            ).alias("Total_Spots"),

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
            ).alias("Vacant_Spots")
        )

        .withColumn(
            "Occupancy_Pct",

            F.when(
                F.col("Total_Spots") > 0,

                F.round(
                    F.col("Occupied_Spots")
                    / F.col("Total_Spots")
                    * 100,
                    2
                )

            ).otherwise(F.lit(0.0))
        )

        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )

        .select(
            "Date",
            "Hour",
            "Total_Spots",
            "Occupied_Spots",
            "Vacant_Spots",
            "Occupancy_Pct",
            "Updated_At"
        )
    )

    save_to_mongo(
        parking_analytics,
        "parking_analytics"
    )


  
    # Analytics 2: peak_hours_analytics
  

    peak_hours = (
        hourly_spots

        .filter(
            F.col("Occupancy_Status") == "occupied"
        )

        .groupBy(
            "Date",
            "Hour"
        )

        .agg(

            F.countDistinct(
                F.struct(
                    "Parking_Lot_Section",
                    "Parking_Spot_ID"
                )
            ).alias("Occupied_Spot_Readings")
        )

        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )

        .select(
            "Date",
            "Hour",
            "Occupied_Spot_Readings",
            "Updated_At"
        )
    )

    save_to_mongo(
        peak_hours,
        "peak_hours_analytics"
    )


    # Analytics 3: section_analytics
   

    section_base = (
        hourly_spots

        .groupBy(
            F.col("Parking_Lot_Section").alias("Section")
        )

        .agg(

            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "occupied",
                    1
                ).otherwise(0)
            ).alias("Occupied"),

            F.sum(
                F.when(
                    F.col("Occupancy_Status") == "vacant",
                    1
                ).otherwise(0)
            ).alias("Vacant")
        )
    )


    duration_by_section = (
        valid_history

        .filter(

            (F.col("Occupancy_Status") == "occupied")

            & F.col("Parking_Duration").isNotNull()

            & (F.col("Parking_Duration") >= 0)
        )

        .groupBy(
            F.col("Parking_Lot_Section").alias("Section")
        )

        .agg(
            F.avg("Parking_Duration").alias("Avg_Duration")
        )
    )


    section_analytics = (
        section_base

        .join(
            duration_by_section,
            "Section",
            "left"
        )

        .withColumn(
            "Avg_Duration",
            F.round("Avg_Duration", 2)
        )

        .withColumn(
            "Occupancy_Pct",

            F.when(

                (F.col("Occupied") + F.col("Vacant")) > 0,

                F.round(

                    F.col("Occupied")
                    / (F.col("Occupied") + F.col("Vacant"))
                    * 100,

                    2
                )

            ).otherwise(F.lit(0.0))
        )
    )


    rank_window = Window.orderBy(
        F.col("Occupancy_Pct").asc()
    )


    section_analytics = (
        section_analytics

        .withColumn(
            "Rare_Usage_Rank",
            F.dense_rank().over(rank_window)
        )

        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )

        .select(
            "Section",
            "Occupied",
            "Vacant",
            "Occupancy_Pct",
            "Avg_Duration",
            "Rare_Usage_Rank",
            "Updated_At"
        )
    )

    save_to_mongo(
        section_analytics,
        "section_analytics"
    )



    # Analytics 4: traffic_analytics


    sessions = (
        valid_history

        .filter(

            F.col("Entry_Time").between(0, 23)

            & F.col("Exit_Time").between(0, 23)

            & F.col("Parking_Duration").isNotNull()
        )

        .withColumn(
            "Date",
            F.to_date("Timestamp")
        )

        .dropDuplicates([
            "Date",
            "Parking_Lot_Section",
            "Parking_Spot_ID",
            "Entry_Time",
            "Exit_Time",
            "Parking_Duration"
        ])
    )


    entered = (
        sessions

        .groupBy(
            "Date",
            F.col("Entry_Time").alias("Hour")
        )

        .agg(
            F.count("*").alias("Cars_Entered")
        )
    )


    exited = (
        sessions

        .groupBy(
            "Date",
            F.col("Exit_Time").alias("Hour")
        )

        .agg(
            F.count("*").alias("Cars_Exited")
        )
    )


    traffic_analytics = (
        entered

        .join(
            exited,
            ["Date", "Hour"],
            "full"
        )

        .fillna(
            0,
            subset=[
                "Cars_Entered",
                "Cars_Exited"
            ]
        )

        .withColumn(
            "Updated_At",
            F.current_timestamp()
        )

        .select(
            "Date",
            "Hour",
            "Cars_Entered",
            "Cars_Exited",
            "Updated_At"
        )
    )

    save_to_mongo(
        traffic_analytics,
        "traffic_analytics"
    )



# 7. Main Streaming Batch Function


def analyze_parking(batch_df, batch_id):

    if not has_rows(batch_df):
        return

    cleaned_df = clean_batch(batch_df)

    if not has_rows(cleaned_df):

        print(
            f"Batch {batch_id}: no valid parking records."
        )

        return

    spark = batch_df.sparkSession

   
    append_new_events(
        spark,
        cleaned_df
    )

 
    history_df = read_from_mongo(
        spark,
        "parking_status"
    )

   
    if "_id" in history_df.columns:
        history_df = history_df.drop("_id")

    history_df = (
        history_df
        .dropDuplicates()
        .cache()
    )

    try:

       
        run_analytics(history_df)

    finally:

        history_df.unpersist()

    print(
        f"Batch {batch_id}: all five analytics collections updated."
    )

