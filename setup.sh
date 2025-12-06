#!/bin/bash

# Setup script for Flink Ad Attribution Pipeline
# Installs prerequisites and starts infrastructure

set -e  # Exit on error

echo "========================================="
echo "Flink Ad Attribution Pipeline Setup"
echo "========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Step 1: Install Java 11
echo -e "${YELLOW}Step 1: Installing Java 11...${NC}"
if command -v java &> /dev/null; then
    echo -e "${GREEN}Java already installed${NC}"
    java -version
else
    echo "Installing Java 11 via Homebrew..."
    brew install openjdk@11

    # Link Java
    sudo ln -sfn /opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk-11.jdk

    echo -e "${GREEN}Java 11 installed!${NC}"
fi
echo ""

# Step 2: Install Maven
echo -e "${YELLOW}Step 2: Installing Maven...${NC}"
if command -v mvn &> /dev/null; then
    echo -e "${GREEN}Maven already installed${NC}"
    mvn -version
else
    echo "Installing Maven via Homebrew..."
    brew install maven
    echo -e "${GREEN}Maven installed!${NC}"
fi
echo ""

# Step 3: Install Docker (if not installed)
echo -e "${YELLOW}Step 3: Checking Docker...${NC}"
if command -v docker &> /dev/null; then
    echo -e "${GREEN}Docker already installed${NC}"
    docker --version
else
    echo -e "${RED}Docker not installed!${NC}"
    echo "Please install Docker Desktop from: https://www.docker.com/products/docker-desktop"
    echo "Then run this script again."
    exit 1
fi
echo ""

# Step 4: Start Kafka via Docker
echo -e "${YELLOW}Step 4: Starting Kafka...${NC}"
if docker ps | grep -q kafka-kraft; then
    echo -e "${GREEN}Kafka already running${NC}"
else
    echo "Starting Kafka container..."
    docker run -d \
        --name kafka-kraft \
        -p 9092:9092 \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
        -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
        -e KAFKA_NUM_PARTITIONS=2 \
        apache/kafka:latest

    echo "Waiting for Kafka to start (30 seconds)..."
    sleep 30
    echo -e "${GREEN}Kafka started!${NC}"
fi
echo ""

# Step 5: Start ClickHouse via Docker
echo -e "${YELLOW}Step 5: Starting ClickHouse...${NC}"
if docker ps | grep -q clickhouse; then
    echo -e "${GREEN}ClickHouse already running${NC}"
else
    echo "Starting ClickHouse container..."
    docker run -d \
        --name clickhouse \
        -p 8123:8123 \
        -p 9000:9000 \
        --ulimit nofile=262144:262144 \
        clickhouse/clickhouse-server:latest

    echo "Waiting for ClickHouse to start (10 seconds)..."
    sleep 10
    echo -e "${GREEN}ClickHouse started!${NC}"
fi
echo ""

# Step 6: Verify infrastructure
echo -e "${YELLOW}Step 6: Verifying infrastructure...${NC}"

echo "Testing ClickHouse..."
if curl -s http://localhost:8123 | grep -q "Ok"; then
    echo -e "${GREEN}✓ ClickHouse is running${NC}"
else
    echo -e "${RED}✗ ClickHouse failed to start${NC}"
    exit 1
fi

echo "Testing Kafka..."
if docker exec kafka-kraft kafka-broker-api-versions.sh --bootstrap-server localhost:9092 &> /dev/null; then
    echo -e "${GREEN}✓ Kafka is running${NC}"
else
    echo -e "${RED}✗ Kafka failed to start${NC}"
    exit 1
fi
echo ""

# Step 7: Create Kafka topics
echo -e "${YELLOW}Step 7: Creating Kafka topics...${NC}"
docker exec kafka-kraft kafka-topics.sh \
    --create --if-not-exists \
    --topic impressions \
    --bootstrap-server localhost:9092 \
    --partitions 2 \
    --replication-factor 1 || true

docker exec kafka-kraft kafka-topics.sh \
    --create --if-not-exists \
    --topic clicks \
    --bootstrap-server localhost:9092 \
    --partitions 2 \
    --replication-factor 1 || true

echo -e "${GREEN}Kafka topics created!${NC}"
echo ""

# Step 8: Set up environment variables
echo -e "${YELLOW}Step 8: Setting up environment variables...${NC}"
if [ -f .env ]; then
    echo ".env file already exists"
else
    echo "Creating .env file..."
    cat > .env << 'EOF'
export ENCRYPTION_KEY="my-super-secret-encryption-key-for-ad-attribution-pipeline-2025"
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"
export CLICKHOUSE_USER="default"
export CLICKHOUSE_PASSWORD=""
EOF
    echo -e "${GREEN}.env file created!${NC}"
fi

echo ""
echo -e "${GREEN}=========================================${NC}"
echo -e "${GREEN}Setup Complete!${NC}"
echo -e "${GREEN}=========================================${NC}"
echo ""
echo "Next steps:"
echo "1. Source environment variables:"
echo "   ${YELLOW}source .env${NC}"
echo ""
echo "2. Build the project:"
echo "   ${YELLOW}mvn clean package${NC}"
echo ""
echo "3. Create ClickHouse tables:"
echo "   ${YELLOW}docker exec -i clickhouse clickhouse-client --multiquery < scripts/clickhouse/create_tables.sql${NC}"
echo ""
echo "4. Run the Flink pipeline:"
echo "   ${YELLOW}./run.sh${NC}"
echo ""
echo "Infrastructure status:"
echo "  - Kafka: http://localhost:9092"
echo "  - ClickHouse: http://localhost:8123"
echo ""
echo "To stop infrastructure:"
echo "  ${YELLOW}docker stop kafka-kraft clickhouse${NC}"
echo ""
