import csv
import json
import logging
import sys
from pathlib import Path
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configuration
KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "parking.raw"

CSV_FILE = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "raw"
    / "parking_events.csv"
)

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)

producer = None
sent_count = 0
failed_count = 0
fatal_error = False

try:
    # Create Kafka Producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
        request_timeout_ms=30000,
        max_block_ms=30000
    )

    logging.info("Connected to Kafka successfully.")

    # Read CSV file
    with open(CSV_FILE, mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            try:
                future = producer.send(
                    TOPIC_NAME,
                    value=row
                )

                # Confirm message delivery
                future.get(timeout=30)
                sent_count += 1

            except KafkaError as error:
                failed_count += 1
                logging.error(f"Message delivery failed: {error}")

    producer.flush()

except Exception as error:
    fatal_error = True
    logging.error(f"Producer error: {error}")

finally:
    if producer is not None:
        producer.close()

    print("\n========== PRODUCER REPORT ==========")
    print(f"Successfully sent: {sent_count}")
    print(f"Failed messages:   {failed_count}")
    print(f"Total processed:   {sent_count + failed_count}")
    print("=======================================")

if failed_count > 0 or fatal_error:
    sys.exit(1)