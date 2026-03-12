# Big Data Stack - Docker Setup

This directory contains Docker Compose configurations for a complete big data stack including:
- **Apache Kafka**: Message broker for streaming data
- **MinIO**: S3-compatible object storage
- **Trino**: Distributed SQL query engine
- **Apache Superset**: Data visualization and exploration platform

## Prerequisites

- Docker Engine 20.10+
- Docker Compose V2
- At least 8GB RAM available for Docker
- Ports available: 8080, 8088, 9000, 9001, 9092

## Quick Start

### Option 1: Use Setup Script (Recommended)

```bash
cd docker
chmod +x setup.sh
./setup.sh
```

### Option 2: Start All Services

```bash
cd docker
docker compose up -d
```

### Option 3: Start Services Individually

```bash
cd docker

# Start Kafka
docker compose -f docker-compose.kafka.yaml up -d

# Start MinIO
docker compose -f docker-compose.minio.yaml up -d

# Start Trino
docker compose -f docker-compose.trino.yaml up -d

# Start Superset
docker compose -f docker-compose.superset.yaml up -d

# Start Consumer (if needed)
docker compose -f docker-compose.consumer.yaml up -d
```

## Service URLs & Credentials

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka | localhost:9092 | - |
| MinIO Console | http://localhost:9001 | admin / password |
| MinIO API | http://localhost:9000 | admin / password |
| Trino UI | http://localhost:8080 | - |
| Superset | http://localhost:8088 | admin / admin |

## Using Trino

Trino is configured with the following catalogs:

### 1. MinIO Catalog (Hive connector)
Query data stored in MinIO using Hive tables:

```sql
-- Show available schemas
SHOW SCHEMAS FROM minio;

-- Create a schema
CREATE SCHEMA minio.myschema WITH (location = 's3a://data/myschema/');

-- Query data
SELECT * FROM minio.myschema.mytable;
```

### 2. Iceberg Catalog
Query Iceberg tables on MinIO:

```sql
-- Show schemas
SHOW SCHEMAS FROM iceberg;

-- Create a table
CREATE TABLE iceberg.myschema.users (
    id INT,
    name VARCHAR,
    email VARCHAR
) WITH (
    format = 'PARQUET',
    location = 's3a://data/iceberg/users/'
);
```

### 3. Kafka Catalog
Query Kafka topics as tables:

```sql
-- Show available topics
SHOW TABLES FROM kafka.default;

-- Query a topic (update topic name in catalog/kafka.properties)
SELECT * FROM kafka.default.your_topic_name;
```

### Connect to Trino CLI

```bash
docker exec -it trino trino
```

## Using Apache Superset

### First Time Setup

1. Access Superset at http://localhost:8088
2. Login with: `admin` / `admin`
3. **Change the default password immediately!**

### Connect Trino to Superset

1. Go to **Data** → **Databases** → **+ Database**
2. Select **Trino** from the list
3. Enter connection details:
   - **Host**: `trino`
   - **Port**: `8080`
   - **Database**: `minio` (or `iceberg`, `kafka`)
   - **Username**: leave empty
   - **Display Name**: `Trino`
4. Test connection and save

### Alternative: Manual Connection String

```
trino://trino:8080/minio
```

## Maintenance

### View Logs

```bash
# All services
docker compose logs -f

# Specific service
docker compose logs -f trino
docker compose logs -f superset
```

### Stop Services

```bash
# Stop all
docker compose down

# Stop specific service
docker compose -f docker-compose.trino.yaml down
docker compose -f docker-compose.superset.yaml down
```

### Restart Services

```bash
# Restart all
docker compose restart

# Restart specific service
docker compose restart trino
docker compose restart superset
```

### Clean Up

```bash
# Stop and remove containers, networks
docker compose down

# Also remove volumes (WARNING: deletes all data)
docker compose down -v
```

## Configuration

### Trino Configuration

Configuration files are located in `docker/trino/`:
- `config.properties`: Main Trino configuration
- `node.properties`: Node-specific settings
- `jvm.config`: JVM settings
- `catalog/*.properties`: Data source connectors

To add a new Kafka topic to query:
1. Edit `docker/trino/catalog/kafka.properties`
2. Update `kafka.table-names` with your topic names
3. Restart Trino: `docker compose restart trino`

### Superset Configuration

Configuration is in `docker/superset/superset_config.py`. Modify settings and restart:

```bash
docker compose restart superset
```

## Troubleshooting

### Trino won't start
- Check memory: Trino requires at least 4GB RAM
- View logs: `docker compose logs trino`
- Verify MinIO and Kafka are running: `docker compose ps`

### Superset initialization fails
- Wait 2-3 minutes for database initialization
- Check logs: `docker compose logs superset`
- Restart: `docker compose restart superset`

### Cannot connect services
- Verify network exists: `docker network ls | grep bigdata-network`
- Check all services are on same network: `docker compose ps`

### Port conflicts
- Check if ports are in use: `sudo netstat -tulpn | grep -E '8080|8088|9000|9001|9092'`
- Stop conflicting services or change ports in docker-compose files

## Performance Tuning

### Trino Memory Settings

Edit `docker/trino/jvm.config` to adjust memory:
```
-Xmx4G  # Change to available memory (e.g., -Xmx8G for 8GB)
```

Edit `docker/trino/config.properties`:
```properties
query.max-memory=4GB  # Total cluster memory
query.max-memory-per-node=2GB  # Per node memory
```

### Superset Performance

Increase cache timeout in `superset_config.py`:
```python
CACHE_CONFIG = {
    'CACHE_DEFAULT_TIMEOUT': 3600,  # 1 hour
}
```

## Architecture

```
┌─────────────┐
│   Superset  │ :8088  (Visualization)
└──────┬──────┘
       │
       ▼
┌─────────────┐
│    Trino    │ :8080  (SQL Query Engine)
└──────┬──────┘
       │
       ├───────────────┬──────────────┐
       ▼               ▼              ▼
┌──────────┐    ┌──────────┐   ┌──────────┐
│  MinIO   │    │  Kafka   │   │  Iceberg │
│  :9000   │    │  :9092   │   │          │
└──────────┘    └──────────┘   └──────────┘
```

## Next Steps

1. Start producing data to Kafka
2. Store data in MinIO (Parquet, CSV, JSON)
3. Query data using Trino
4. Create visualizations in Superset
5. Build dashboards for analytics

## Additional Resources

- [Trino Documentation](https://trino.io/docs/current/)
- [Apache Superset Documentation](https://superset.apache.org/docs/intro)
- [MinIO Documentation](https://min.io/docs/minio/linux/index.html)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
