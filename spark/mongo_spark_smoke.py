import os
from pyspark.sql import SparkSession

uri = os.environ["MONGO_URI"]

spark = SparkSession.builder.appName("MongoSparkConnectorTest").getOrCreate()

data = [(1, "connector works")]
df = spark.createDataFrame(data, ["id", "status"])

df.write.format("mongodb") \
    .mode("overwrite") \
    .option("connection.uri", uri) \
    .option("database", "smart_parking") \
    .option("collection", "connector_test") \
    .save()

result = spark.read.format("mongodb") \
    .option("connection.uri", uri) \
    .option("database", "smart_parking") \
    .option("collection", "connector_test") \
    .load()

result.show()
print("MONGO_SPARK_CONNECTOR_TEST = SUCCESS")

spark.stop()
