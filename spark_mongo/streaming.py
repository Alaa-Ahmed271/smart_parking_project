
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

from analytics import analyze_parking


spark = (
    SparkSession.builder
    .appName("SmartParkingStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Schema matching the JSON sent by NiFi
input_schema = StructType([
    StructField("Timestamp", StringType(), True),
    StructField("Parking_Spot_ID", IntegerType(), True),
    StructField("Parking_Lot_Section", StringType(), True),
    StructField("Occupancy_Status", StringType(), True),
    StructField("Parking_Duration", DoubleType(), True),
    StructField("Entry_Time", IntegerType(), True),
    StructField("Exit_Time", IntegerType(), True)
])


# Read data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "parking.clean")
    .option("startingOffsets", "earliest")
    .load()
)


# Parse JSON messages
parsed_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        input_schema
    ).alias("data")
)


# Extract fields from parsed JSON
parking_df = parsed_df.select("data.*")


# Filter invalid JSON records
parking_df = parking_df.filter(
    col("Timestamp").isNotNull()
)


# Process each micro-batch
def process_batch(batch_df, batch_id):
    analyze_parking(batch_df, batch_id)


# Start Streaming Query
query = (
    parking_df.writeStream
    .outputMode("append")
    .foreachBatch(process_batch)
    .option("checkpointLocation", "/tmp/parking-checkpoint")
    .start()
)


print("Smart Parking Streaming Started Successfully!")

query.awaitTermination()
