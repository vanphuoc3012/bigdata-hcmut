# Big Data Log Processing Pipeline

A real-time data processing pipeline for network intrusion detection. This project ingests network flow logs, normalizes them using PySpark, and stores the processed data in an S3-compatible data lake.

## Architecture

The pipeline uses a microservices approach orchestrated with Docker:

```mermaid
flowchart TD
    A1[CICIDS2017 CSVs] --> P
    A2[UNSW-NB15 CSVs] --> P
    A3[CIC-DDoS2019 CSVs] --> P

    P[log-producer container\nreads CSVs, converts to JSON]

    P -->|topic: raw-cicids| K

    K[Kafka Cluster\nIngestion Buffer]

    K -->|reads raw topics| J1

    J1[Spark Job — Normalize\nMap schemas → unified schema]

    J1 -->|Storage\nColumnar Parquet| S3_1

    S3_1[MinIO / S3-Compatible\ns3://data/normalized-logs/]
```

### Components
- **Log Producer**: Simulates high-velocity network traffic ingestion.
- **Kafka**: Buffers raw events for reliable processing.
- **PySpark Consumer**: Performs real-time normalization and partitioning.
- **MinIO**: Acts as the central data lake for persistent storage.

## Prerequisites
- **Docker** and **Docker Compose**
- **Python 3.x** (optional, for local script execution)

## Quick Start

### 1. Prepare the Dataset
Download and extract the network intrusion dataset into the `./data` directory:

```bash
curl -L -o ./network-intrusion-dataset.zip \
  https://www.kaggle.com/api/v1/datasets/download/chethuhn/network-intrusion-dataset

unzip ./network-intrusion-dataset.zip -d ./data
```

### 2. Start the Pipeline
Launch the infrastructure and processing services:

```bash
docker compose -f docker/docker-compose.yaml up --build -d
```

### 3. Verify Execution
Check the status of the producer and consumer services:

```bash
docker compose -f docker/docker-compose.yaml logs -f producer consumer
```

You can also access the MinIO console at `http://localhost:9001` (login: `admin`/`password`) to view the processed Parquet files in the `data` bucket.

## Cleanup
To stop all services and remove containers:

```bash
docker compose -f docker/docker-compose.yaml down
```

To remove all persistent data (including Kafka and MinIO volumes):

```bash
docker compose -f docker/docker-compose.yaml down -v
```