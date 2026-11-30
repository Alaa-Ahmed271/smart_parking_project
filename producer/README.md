\# Kafka Producer



\## Responsibility

Read parking events from the CSV dataset and publish them to Apache Kafka.



\## Source Dataset

`data/raw/parking\_events.csv`



\## Kafka Configuration

\- Bootstrap Server: `localhost:9092`

\- Topic: `parking.raw`

\- Message Format: JSON



\## Producer Responsibilities

1\. Read CSV records.

2\. Convert each record into a JSON message.

3\. Publish messages to `parking.raw`.

4\. Confirm message delivery.

5\. Handle sending and connection errors.

6\. Report successful and failed messages.



\## Data Types

The Producer preserves source values as strings. Data cleaning and type conversion are handled by Apache NiFi.



\## Installation

```powershell

py -m pip install kafka-python

```



\## Run

From the project root:



```powershell

py producer/producer.py

```



\## Expected Dataset

\- Total records: 1000

\- Expected messages per run: 1000



\## Latest Test

\- Successfully sent: 1000

\- Failed messages: 0

\- Kafka topic: `parking.raw`



