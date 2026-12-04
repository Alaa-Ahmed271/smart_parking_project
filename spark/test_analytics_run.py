import analytics

from pyspark.sql import SparkSession

analytics.MONGO_DATABASE = "smart_parking_test"

analyze_parking = analytics.analyze_parking
read_from_mongo = analytics.read_from_mongo
spark = (
    SparkSession.builder
    .appName("TestParkingAnalytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [
    ("2026-12-03 08:00:00", 1, "Zone A", "Occupied", 2, 8, 10),
    ("2026-12-03 09:00:00", 1, "Zone A", "Vacant", 2, 8, 10),
    ("2026-12-03 09:15:00", 2, "Zone A", "Occupied", 3, 9, 12),
    ("2026-12-03 10:00:00", 1, "Zone B", "Occupied", 4, 10, 14),
    ("2026-12-03 11:00:00", 2, "Zone B", "Vacant", 1, 10, 11),
]

columns = [
    "Timestamp",
    "Parking_Spot_ID",
    "Parking_Lot_Section",
    "Occupancy_Status",
    "Parking_Duration",
    "Entry_Time",
    "Exit_Time"
]

test_df = spark.createDataFrame(data, columns)

try:
    analyze_parking(test_df, 999)

    collections = [
        "parking_status",
        "parking_analytics",
        "peak_hours_analytics",
        "section_analytics",
        "traffic_analytics"
    ]

    for collection in collections:
        print(f"\n===== {collection} =====")

        result = read_from_mongo(spark, collection)

        if "_id" in result.columns:
            result = result.drop("_id")

        result.show(truncate=False)

    print("\nANALYTICS TEST SUCCESS")

finally:
    spark.stop()
