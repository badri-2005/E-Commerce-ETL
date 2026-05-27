# Kafka ETL Pipeline to Snowflake

## Introduction
This project implements a real-time ETL pipeline using Kafka and Python. It generates event data, validates and filters the stream, and loads clean records into Snowflake for analytics and dashboarding.

The pipeline follows three phases:
- Producer phase: creates and publishes raw events to Kafka.
- Stream processor phase: validates events and forwards only clean records.
- Snowflake consumer phase: batches clean events and inserts them into Snowflake.

## Tools Required
- Python 3.x
- Docker
- Snowflake Cloud account
- Snowflake Dashboard (Snowsight)
- Kafka (via Docker container)
- Optional: Kafka UI (included in `docker-compose.yml`)

## Project Structure
```text
Kafka-ETL/
|-- docker-compose.yml
|-- producer.py
|-- stream_processor.py
|-- snowflake_consumer.py
|-- requirements.txt
|-- Readme.md
```

## Steps Involved

### 1. Environment Setup
1. Install Python 3.x.
2. Install Docker Desktop.
3. Create and activate a Python virtual environment.
4. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

### 2. Start Kafka Services
1. Start Kafka and Kafka UI:
   ```bash
   docker compose up -d
   ```
2. Kafka broker is available on `localhost:29092`.
3. Kafka UI is available at `http://localhost:8080`.

### 3. Producer Phase (`producer.py`)
1. Generates simulated customer events every second.
2. Creates both valid and invalid events for stream validation testing.
3. Publishes events to Kafka topic: `raw_events`.
4. Message key is `customer_id`; value is JSON event payload.

Run:
```bash
python producer.py
```

### 4. Stream Processor Phase (`stream_processor.py`)
1. Consumes messages from topic: `raw_events`.
2. Validates required fields:
   - `customer_id` must exist
   - `event_type` must be one of `PAGE_VIEW`, `ADD_TO_CART`, `PURCHASE`
   - `amount` must be greater than 0
   - `currency` must exist
   - `is_valid` must be `True`
3. Forwards valid events to topic: `clean_events`.
4. Drops invalid events and commits offsets.

Run:
```bash
python stream_processor.py
```

### 5. Snowflake Consumer Phase (`snowflake_consumer.py`)
1. Consumes validated events from topic: `clean_events`.
2. Buffers records in batches (default batch size: `10`).
3. Converts records to a Pandas DataFrame.
4. Loads batch into Snowflake table: `KAFKA_EVENTS_SILVER`.
5. Commits Kafka offsets only after successful Snowflake insert.

Run:
```bash
python snowflake_consumer.py
```

### 6. Verify Data in Snowflake Dashboard
1. Open Snowflake Dashboard (Snowsight).
2. Navigate to your database and schema (`KAFKA_DB.STREAMING`).
3. Query table `KAFKA_EVENTS_SILVER` to verify loaded events.
4. Build charts/dashboards from inserted event data.

## Suggested Execution Order
1. `docker compose up -d`
2. `python producer.py`
3. `python stream_processor.py`
4. `python snowflake_consumer.py`

## Notes
- Ensure Snowflake credentials, warehouse, database, and schema are configured correctly in `snowflake_consumer.py`.
- Keep all three Python scripts running simultaneously for continuous streaming.
