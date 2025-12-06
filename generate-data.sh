#!/bin/bash

# Script to generate test data for the pipeline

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
echo -e "${GREEN}Generating Test Data${NC}"
echo -e "${GREEN}=========================================${NC}"
echo ""

echo -e "${YELLOW}Will generate:${NC}"
echo "  - 100 impressions (one every 100ms)"
echo "  - 50 clicks (one every 200ms)"
echo "  - ~10% duplicates (for testing deduplication)"
echo "  - ~5% malformed events (for testing error handling)"
echo ""

echo -e "${YELLOW}Starting data generator...${NC}"
echo ""

# Run the data generator
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar \
    com.flink.attribution.producers.MockDataGenerator

echo ""
echo -e "${GREEN}Data generation complete!${NC}"
echo ""
echo "Check the Flink logs and ClickHouse to see the results:"
echo "  docker exec -it clickhouse clickhouse-client"
echo "  SELECT count() FROM raw_events;"
