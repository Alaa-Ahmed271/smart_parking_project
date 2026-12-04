
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)
from analytics import analyze_parking

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("SmartParkingStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Define Data Schema
schema = StructType([
    StructField("Timestamp", StringType(), True),
    StructField("Parking_Spot_ID", IntegerType(), True),
    StructField("Parking_Lot_Section", StringType(), True),
    StructField("Occupancy_Status", StringType(), True),
    StructField("Parking_Duration", IntegerType(), True),
    StructField("Entry_Time", IntegerType(), True),
    StructField("Exit_Time", IntegerType(), True)
])

# 3. Read data from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:19092") \
    .option("subscribe", "parking.clean") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Convert Kafka messages to JSON DataFrame
json_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

parking_df = json_df.select("data.*")

# 5. Send streaming data to analytics and display it

def process_batch(batch_df, batch_id):
    analyze_parking(batch_df, batch_id)
    batch_df.show(truncate=False)


query = parking_df.writeStream \
    .outputMode("append") \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/parking-checkpoint") \
    .start()

query.awaitTermination()
