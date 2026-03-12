#!/bin/bash

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Big Data Stack Setup ===${NC}"
echo ""

# Start Kafka
echo -e "${YELLOW}Starting Kafka...${NC}"
docker compose -f docker-compose.kafka.yaml up -d

# Wait for Kafka to be ready
echo -e "${YELLOW}Waiting for Kafka to be ready...${NC}"
sleep 10

# Start MinIO
echo -e "${YELLOW}Starting MinIO...${NC}"
docker compose -f docker-compose.minio.yaml up -d

# Wait for MinIO to be ready
echo -e "${YELLOW}Waiting for MinIO to be ready...${NC}"
sleep 10

# Start Trino
echo -e "${YELLOW}Starting Trino...${NC}"
docker compose -f docker-compose.trino.yaml up -d

# Wait for Trino to be ready
echo -e "${YELLOW}Waiting for Trino to be ready...${NC}"
sleep 15

# Start Superset
echo -e "${YELLOW}Starting Superset (this may take a few minutes)...${NC}"
docker compose -f docker-compose.superset.yaml up -d

echo ""
echo -e "${GREEN}=== Setup Complete ===${NC}"
echo ""
echo "Services available at:"
echo "  - Kafka: localhost:9092"
echo "  - MinIO Console: http://localhost:9001 (admin/password)"
echo "  - MinIO API: http://localhost:9000"
echo "  - Trino: http://localhost:8080"
echo "  - Superset: http://localhost:8088 (admin/admin)"
echo ""
echo "Please wait a few minutes for all services to fully initialize."
echo "Check service status with: docker compose ps"
