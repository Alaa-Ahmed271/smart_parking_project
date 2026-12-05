
FROM apache/spark:4.0.2-python3

USER root

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

# Install PyMongo
RUN pip3 install --no-cache-dir pymongo

WORKDIR /opt/spark

# Start Spark Streaming
CMD [
    "spark-submit",
    "--packages",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2,org.mongodb.spark:mongo-spark-connector_2.13:11.2.0",
    "/opt/app/streaming.py"
]

