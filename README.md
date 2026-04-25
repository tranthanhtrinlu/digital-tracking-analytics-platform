# Digital Transformation Tracking Analytics Platform

## 1. Project Overview

This project demonstrates how a manual CSV-based tracking process can be transformed into an automated near real-time data analytics platform.

The platform ingests raw tracking events from CSV, replays them into Kafka, processes streaming data with Spark Structured Streaming, stores raw events in Cassandra, stores analytical metrics in MySQL, validates data quality with Airflow, and visualizes business KPIs in Grafana.

This project is designed as a portfolio project for a Fresher / Junior Data Engineer role.

---

## 2. Business Problem

Many companies still analyze user activity logs manually from CSV files. This creates several problems:

- Raw tracking data is not centralized.
- Business users cannot monitor events in near real time.
- Data quality checks are manual or missing.
- Dashboards are not automatically updated.
- The system is difficult to scale when event volume increases.

This project solves the problem by building a digital data platform that automates the full data pipeline from ingestion to dashboarding.

---

## 3. Architecture

The system follows a near real-time data engineering architecture:

```text
CSV Tracking Data
        |
        v
Python Producer
        |
        v
Apache Kafka
        |
        v
Spark Structured Streaming
        |
        +---------------------> Cassandra Raw Data Lake
        |
        +---------------------> MySQL Data Warehouse
                                      |
                                      v
                                Grafana Dashboard

Airflow is used to orchestrate replay jobs and data quality checks.
```

### Architecture Diagram

![Architecture](docs/architecture.png)

---

## 4. Tech Stack

| Category | Tools |
|---|---|
| Programming | Python, SQL, PySpark |
| Streaming | Apache Kafka |
| Processing | Apache Spark Structured Streaming |
| Orchestration | Apache Airflow |
| Raw Storage | Cassandra |
| Data Warehouse | MySQL |
| Dashboard | Grafana |
| Containerization | Docker, Docker Compose |

---

## 5. Data Pipeline Flow

1. Raw tracking data is stored in `data/raw/tracking.csv`.
2. A Python producer reads the CSV file and sends events into Kafka topic `tracking_events`.
3. Spark Structured Streaming consumes events from Kafka.
4. Spark parses, cleans, and transforms raw JSON events.
5. Raw events are written into Cassandra as a raw data lake layer.
6. Aggregated hourly metrics are written into MySQL as a warehouse layer.
7. Airflow runs replay and data quality workflows.
8. Grafana connects to MySQL and visualizes business KPIs.

---

## 6. Dataset

The dataset represents raw user interaction events from a recruitment or marketing tracking platform.

Main fields include:

| Column | Description |
|---|---|
| `event_id` | Unique event identifier |
| `event_time` | Event timestamp |
| `event_date` | Event date |
| `event_hour` | Event hour |
| `custom_track` | Event type such as click, alive, unqualified |
| `uid` | User identifier |
| `job_id` | Job identifier |
| `campaign_id` | Campaign identifier |
| `group_id` | Group identifier |
| `publisher_id` | Publisher identifier |
| `bid` | Bid value |
| `utm_source` | Marketing source |

A small sample file is available at:

```text
data/sample/tracking_sample.csv
```

The full raw dataset is not committed to GitHub because it can be large.

---

## 7. Docker Services

The project is containerized using Docker Compose.

Main services:

- Zookeeper
- Kafka
- Spark Master
- Spark Worker
- Cassandra
- MySQL
- Grafana

### Docker Containers

![Docker Containers](docs/docker-containers.png)

---

## 8. Kafka Ingestion

Kafka is used to simulate near real-time event ingestion.

Kafka topic:

```text
tracking_events
```

The Python producer reads rows from `tracking.csv`, converts each row into a JSON event, and sends it to Kafka. A small delay can be added between messages to simulate streaming data.

Main script:

```text
scripts/replay_csv_to_kafka.py
```

---

## 9. Spark Structured Streaming

Spark Structured Streaming reads events from Kafka, parses JSON records, cleans event fields, and writes data into two storage layers.

### Raw Layer

```text
Cassandra: logs.tracking_raw_kafka
```

### Warehouse Layer

```text
MySQL: fact_events_hourly_final
MySQL: fact_campaign_hourly
```

Main Spark job:

```text
jobs/spark_streaming_kafka_to_cassandra_mysql.py
```

### Spark Streaming UI

![Spark Streaming UI](docs/spark-streaming-ui.png)

---

## 10. Cassandra Raw Data Lake

Cassandra stores immutable raw tracking events for replay, debugging, and audit purposes.

Table:

```text
logs.tracking_raw_kafka
```

This layer acts as the raw data lake of the platform.

### Cassandra Final Table

![Cassandra Final Table](docs/cassandra-final-table.png)

---

## 11. MySQL Data Warehouse

MySQL stores aggregated business metrics for dashboarding and reporting.

Main tables:

```text
fact_events_hourly_final
fact_campaign_hourly
dq_check_results
etl_run_log
```

The warehouse layer is used by Grafana to visualize event activity and data quality results.

### MySQL Final Table

![MySQL Final Table](docs/mysql-final-table.png)

---

## 12. Data Quality Checks

Data quality checks are implemented in Python and can be triggered manually or through Airflow.

The data quality process validates:

- MySQL fact table is not empty.
- Required fields are not null.
- Event types are valid.
- Quality check results are stored in MySQL.

Main script:

```text
jobs/data_quality_checks.py
```

Results are stored in:

```text
dq_check_results
```

### MySQL Quality Log

![MySQL Quality Log](docs/mysql-quality-log.png)

---

## 13. Airflow Orchestration

Airflow is used to orchestrate pipeline operations.

DAGs:

```text
replay_tracking_csv_to_kafka
quality_checks_tracking_pipeline
```

Airflow helps automate:

- CSV replay into Kafka
- Data quality validation
- Pipeline monitoring

### Airflow DAGs

![Airflow DAGs](docs/airflow-dags.png)

### Airflow Quality Check Success

![Airflow Quality Check Success](docs/airflow-quality-check-success.png)

---

## 14. Grafana Dashboard

Grafana connects to MySQL and visualizes business KPIs.

Dashboard panels include:

- Events Over Time
- Events by Type
- Unique Users Over Time
- Total Bid by Hour
- Data Quality Status

### Grafana Dashboard

![Grafana Dashboard](docs/grafana-dashboard.png)

---

## 15. How to Run

### Step 1: Start Docker Services

```bash
docker compose up -d
```

Check running containers:

```bash
docker ps
```

---

### Step 2: Create Cassandra Schema

```bash
docker cp sql/cassandra_schema.cql dt-cassandra:/tmp/cassandra_schema.cql
docker exec -it dt-cassandra cqlsh -f /tmp/cassandra_schema.cql
```

---

### Step 3: Create MySQL Tables

```bash
docker exec -i dt-mysql mysql -uroot -proot etl_dw < sql/init_mysql.sql
```

---

### Step 4: Create Kafka Topic

```bash
docker exec -it dt-kafka bash
```

Inside Kafka container:

```bash
kafka-topics --create \
  --if-not-exists \
  --topic tracking_events \
  --bootstrap-server dt-kafka:29092 \
  --partitions 1 \
  --replication-factor 1
```

Exit container:

```bash
exit
```

---

### Step 5: Run Spark Streaming Job

```bash
docker exec -it dt-spark-master bash
```

Inside Spark master container:

```bash
/opt/spark/bin/spark-submit \
  --master spark://dt-spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1,com.mysql:mysql-connector-j:8.0.33 \
  /opt/project/jobs/spark_streaming_kafka_to_cassandra_mysql.py
```

---

### Step 6: Replay CSV Data to Kafka

Open another terminal and run:

```bash
python scripts/replay_csv_to_kafka.py
```

---

### Step 7: Run Data Quality Checks

```bash
python jobs/data_quality_checks.py
```

---

## 16. Project Structure

```text
digital-tracking-analytics-platform/
│
├── dags/
│   ├── quality_checks_tracking_pipeline.py
│   └── replay_tracking_csv_to_kafka.py
│
├── data/
│   ├── raw/
│   │   └── tracking.csv
│   └── sample/
│       └── tracking_sample.csv
│
├── docs/
│   ├── airflow-dags.png
│   ├── airflow-quality-check-success.png
│   ├── architecture.png
│   ├── cassandra-final-table.png
│   ├── docker-containers.png
│   ├── grafana-dashboard.png
│   ├── mysql-final-table.png
│   ├── mysql-quality-log.png
│   └── spark-streaming-ui.png
│
├── jobs/
│   ├── data_quality_checks.py
│   └── spark_streaming_kafka_to_cassandra_mysql.py
│
├── scripts/
│   ├── check_data.py
│   ├── create_kafka_topics.sh
│   └── replay_csv_to_kafka.py
│
├── sql/
│   ├── cassandra_schema.cql
│   └── init_mysql.sql
│
├── .gitignore
├── docker-compose.yml
├── README.md
└── requirements.txt
```

---

## 17. Project Results

This project successfully builds a complete near real-time data pipeline:

- Ingested raw tracking events from CSV into Kafka.
- Processed streaming events using Spark Structured Streaming.
- Stored raw event data in Cassandra.
- Stored aggregated analytical metrics in MySQL.
- Built automated data quality checks.
- Orchestrated workflows with Airflow.
- Visualized business KPIs in Grafana.
- Containerized the full platform using Docker Compose.

---

## 18. Project Highlights

- Built an end-to-end near real-time data pipeline from CSV to dashboard.
- Used Kafka to simulate real-time event ingestion.
- Used Spark Structured Streaming for scalable data processing.
- Designed a raw data lake layer with Cassandra.
- Designed a warehouse layer with MySQL.
- Added Airflow orchestration and automated data quality checks.
- Built Grafana dashboards for business KPI monitoring.
- Used Docker Compose to run the full data platform locally.

---

## 19. Skills Demonstrated

This project demonstrates practical Data Engineering skills, including:

- Batch and streaming data ingestion
- Kafka producer implementation
- Spark Structured Streaming
- Data lake design with Cassandra
- Data warehouse modeling with MySQL
- Data quality validation
- Workflow orchestration with Airflow
- Dashboard development with Grafana
- Docker-based local data platform setup
- End-to-end pipeline documentation

---

## 20. Author

**Tran Thanh Tri**  
Fresher Data Engineer  
Ho Chi Minh City, Vietnam