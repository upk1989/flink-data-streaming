#!/bin/bash

# Run script for Flink Ad Attribution Pipeline

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

# Load environment variables
if [ -f .env ]; then
    source .env
else
    echo -e "${RED}Error: .env file not found!${NC}"
    echo "Run ./setup.sh first"
    exit 1
fi

# Check if JAR exists
if [ ! -f target/flink-ad-attribution-1.0-SNAPSHOT.jar ]; then
    echo -e "${RED}Error: JAR file not found!${NC}"
    echo "Run: mvn clean package"
    exit 1
fi

echo -e "${GREEN}=========================================${NC}"
echo -e "${GREEN}Running Flink Ad Attribution Pipeline${NC}"
echo -e "${GREEN}=========================================${NC}"
echo ""

echo -e "${YELLOW}Configuration:${NC}"
echo "  Kafka: $KAFKA_BOOTSTRAP_SERVERS"
echo "  ClickHouse: $CLICKHOUSE_URL"
echo "  Encryption Key: ${ENCRYPTION_KEY:0:10}..."
echo ""

echo -e "${YELLOW}Starting Flink job...${NC}"
echo "Press Ctrl+C to stop"
echo ""

# Run the Flink job
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar \
    com.flink.attribution.AdAttributionJob
