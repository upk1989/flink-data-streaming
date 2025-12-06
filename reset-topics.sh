#!/bin/bash

# Script to reset Kafka topics by deleting and recreating them

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${YELLOW}=========================================${NC}"
echo -e "${YELLOW}Resetting Kafka Topics${NC}"
echo -e "${YELLOW}=========================================${NC}"
echo ""

# Check if Kafka is running
if ! docker ps | grep -q kafka-kraft; then
    echo -e "${RED}Error: Kafka container is not running!${NC}"
    echo "Run ./setup.sh first"
    exit 1
fi

TOPICS=("impressions" "clicks" "orders")

for TOPIC in "${TOPICS[@]}"; do
    echo -e "${YELLOW}Deleting topic: $TOPIC${NC}"
    docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh \
        --delete \
        --topic $TOPIC \
        --bootstrap-server localhost:9092 2>/dev/null || echo "  Topic $TOPIC doesn't exist, skipping..."

    echo -e "${GREEN}Creating topic: $TOPIC${NC}"
    docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh \
        --create \
        --topic $TOPIC \
        --bootstrap-server localhost:9092 \
        --partitions 3 \
        --replication-factor 1
    echo ""
done

echo -e "${GREEN}=========================================${NC}"
echo -e "${GREEN}Kafka topics have been reset!${NC}"
echo -e "${GREEN}=========================================${NC}"
echo ""
echo -e "${YELLOW}Next steps:${NC}"
echo "  1. Run ./generate-data.sh to generate fresh test data"
echo "  2. Run ./run.sh to start the Flink pipeline"
echo ""
