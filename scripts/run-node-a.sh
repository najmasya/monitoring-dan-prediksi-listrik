#!/bin/bash
# Node A - Hybrid Streaming dengan Open Meteo Multi-Location
# Script untuk menjalankan Node A dengan berbagai mode

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODE_A_DIR="$PROJECT_ROOT/deploy/node-a-ingest"
ENV_FILE="$PROJECT_ROOT/.env"

# Check if .env exists
if [ ! -f "$ENV_FILE" ]; then
    echo -e "${RED}Error: .env file not found at $ENV_FILE${NC}"
    echo "Please copy .env.example to .env and configure it first."
    exit 1
fi

# Load environment variables
export $(grep -v '^#' "$ENV_FILE" | xargs)

print_header() {
    echo -e "${BLUE}"
    echo "╔══════════════════════════════════════════════════════════╗"
    echo "║               Node A - Hybrid Streaming                  ║"
    echo "║      Electricity Maps (Batch) + Open Meteo (Stream)      ║"
    echo "╚══════════════════════════════════════════════════════════╝"
    echo -e "${NC}"
}

print_mode_info() {
    echo -e "${YELLOW}"
    echo "📡 Streaming Configuration:"
    echo "──────────────────────────────────────────────────────────"
    echo "Open Meteo Locations:"
    echo "  • Jakarta    (-6.2088, 106.8456)  - Weight: 40%"
    echo "  • Surabaya   (-7.2575, 112.7521)  - Weight: 25%"
    echo "  • Medan      (3.5952, 98.6722)    - Weight: 20%"
    echo "  • Makassar   (-5.1477, 119.4327)  - Weight: 15%"
    echo ""
    echo "Kafka Topics:"
    echo "  • weather_jakarta    • weather_surabaya"
    echo "  • weather_medan      • weather_makassar"
    echo "  • demand             • generation"
    echo "  • fuel_generation    • national_summary"
    echo "  • dlq (Dead Letter Queue)"
    echo -e "${NC}"
}

check_dependencies() {
    echo -e "${BLUE}Checking dependencies...${NC}"
    
    # Check Docker
    if ! command -v docker &> /dev/null; then
        echo -e "${RED}Error: Docker is not installed${NC}"
        exit 1
    fi
    
    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        echo -e "${YELLOW}Warning: docker-compose not found, trying docker compose...${NC}"
        if ! docker compose version &> /dev/null; then
            echo -e "${RED}Error: Docker Compose is not available${NC}"
            exit 1
        fi
        DOCKER_COMPOSE_CMD="docker compose"
    else
        DOCKER_COMPOSE_CMD="docker-compose"
    fi
    
    # Check Tailscale IPs
    echo -e "${BLUE}Checking Tailscale configuration...${NC}"
    if [ -z "$NODE_A_TS_IP" ]; then
        echo -e "${RED}Error: NODE_A_TS_IP not set in .env${NC}"
        exit 1
    fi
    if [ -z "$NODE_B_TS_IP" ]; then
        echo -e "${RED}Error: NODE_B_TS_IP not set in .env${NC}"
        exit 1
    fi
    if [ -z "$NODE_D_TS_IP" ]; then
        echo -e "${RED}Error: NODE_D_TS_IP not set in .env${NC}"
        exit 1
    fi
    
    echo -e "${GREEN}✓ All dependencies checked${NC}"
}

start_services() {
    echo -e "${BLUE}Starting Node A services...${NC}"
    
    cd "$NODE_A_DIR"
    
    echo "Starting Kafka cluster..."
    $DOCKER_COMPOSE_CMD up -d kafka kafka-init
    
    echo "Waiting for Kafka to be ready..."
    sleep 10
    
    echo "Starting all services..."
    $DOCKER_COMPOSE_CMD up -d
    
    echo -e "${GREEN}✓ Node A services started${NC}"
}

stop_services() {
    echo -e "${BLUE}Stopping Node A services...${NC}"
    
    cd "$NODE_A_DIR"
    $DOCKER_COMPOSE_CMD down
    
    echo -e "${GREEN}✓ Node A services stopped${NC}"
}

restart_services() {
    echo -e "${BLUE}Restarting Node A services...${NC}"
    
    cd "$NODE_A_DIR"
    $DOCKER_COMPOSE_CMD restart
    
    echo -e "${GREEN}✓ Node A services restarted${NC}"
}

check_status() {
    echo -e "${BLUE}Checking Node A status...${NC}"
    
    cd "$NODE_A_DIR"
    
    # Check containers
    echo "Container Status:"
    $DOCKER_COMPOSE_CMD ps
    
    # Check Kafka topics
    echo -e "\nKafka Topics:"
    docker exec node-a-ingest-kafka-1 \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --list || echo "Kafka not ready"
    
    # Check service health
    echo -e "\nService Health:"
    
    # Check batch ingest health
    if curl -s "http://localhost:8081/health" > /dev/null 2>&1; then
        echo -e "  Batch Ingest: ${GREEN}✓ Healthy${NC}"
    else
        echo -e "  Batch Ingest: ${RED}✗ Unhealthy${NC}"
    fi
    
    # Check if producer is creating healthy file
    if docker exec node-a-ingest-producer-1 sh -c "test -f /tmp/healthy && echo 'found'" > /dev/null 2>&1; then
        echo -e "  Producer: ${GREEN}✓ Healthy${NC}"
    else
        echo -e "  Producer: ${YELLOW}⚠ Starting up${NC}"
    fi
    
    # Check if consumer is creating healthy file
    if docker exec node-a-ingest-consumer-1 sh -c "test -f /tmp/healthy && echo 'found'" > /dev/null 2>&1; then
        echo -e "  Consumer: ${GREEN}✓ Healthy${NC}"
    else
        echo -e "  Consumer: ${YELLOW}⚠ Starting up${NC}"
    fi
}

view_logs() {
    echo -e "${BLUE}Viewing logs for service: $1${NC}"
    
    cd "$NODE_A_DIR"
    
    case $1 in
        "kafka")
            $DOCKER_COMPOSE_CMD logs -f kafka
            ;;
        "producer")
            $DOCKER_COMPOSE_CMD logs -f producer
            ;;
        "consumer")
            $DOCKER_COMPOSE_CMD logs -f consumer
            ;;
        "batch")
            $DOCKER_COMPOSE_CMD logs -f batch-ingest
            ;;
        "all")
            $DOCKER_COMPOSE_CMD logs -f
            ;;
        *)
            echo "Available services: kafka, producer, consumer, batch, all"
            ;;
    esac
}

test_batch_ingestion() {
    echo -e "${BLUE}Testing batch ingestion...${NC}"
    
    echo "Testing health endpoint:"
    curl -s "http://localhost:8081/health" | jq . || echo "Health check failed"
    
    echo -e "\nTesting batch run (simulated):"
    curl -X POST "http://localhost:8081/run" \
        -H "X-Token: $JOB_RUNNER_TOKEN" \
        -H "Content-Type: application/json" \
        -d '{"dataset":"test","simulate":true}' \
        -s | jq . || echo "Batch run failed"
}

test_streaming() {
    echo -e "${BLUE}Testing streaming producer...${NC}"
    
    echo "Running single streaming cycle:"
    docker exec node-a-ingest-producer-1 \
        python -m app.multilocation_producer \
        --single-cycle \
        --test
    
    echo -e "\nChecking Kafka messages:"
    for location in jakarta surabaya medan makassar; do
        echo -e "\nLast message in weather_$location:"
        docker exec node-a-ingest-kafka-1 \
            /opt/kafka/bin/kafka-console-consumer.sh \
            --bootstrap-server localhost:9092 \
            --topic "weather_$location" \
            --from-beginning \
            --max-messages 1 \
            --timeout-ms 5000 2>/dev/null | tail -1 | jq -r '.data.temperature_2m // "No messages"' | \
            xargs -I {} echo "  $location: {}°C" || echo "  $location: No messages"
    done
}

setup_kafka_topics() {
    echo -e "${BLUE}Setting up Kafka topics...${NC}"
    
    cd "$NODE_A_DIR"
    
    # Stop and remove existing Kafka
    $DOCKER_COMPOSE_CMD stop kafka
    $DOCKER_COMPOSE_CMD rm -f kafka
    
    # Remove Kafka data volume
    docker volume rm node-a-ingest_kafka_data 2>/dev/null || true
    
    # Start fresh
    $DOCKER_COMPOSE_CMD up -d kafka kafka-init
    
    echo "Waiting for Kafka initialization..."
    sleep 15
    
    echo -e "${GREEN}✓ Kafka topics created${NC}"
}

update_config() {
    echo -e "${BLUE}Updating configuration...${NC}"
    
    # Reload environment
    export $(grep -v '^#' "$ENV_FILE" | xargs)
    
    # Update Docker Compose
    cd "$NODE_A_DIR"
    $DOCKER_COMPOSE_CMD down
    $DOCKER_COMPOSE_CMD up -d
    
    echo -e "${GREEN}✓ Configuration updated${NC}"
}

show_help() {
    print_header
    echo -e "${GREEN}Usage: $0 [command]${NC}"
    echo ""
    echo "Commands:"
    echo "  start        Start all Node A services"
    echo "  stop         Stop all Node A services"
    echo "  restart      Restart all Node A services"
    echo "  status       Check status of services"
    echo "  logs [service] View logs (kafka|producer|consumer|batch|all)"
    echo "  test-batch   Test batch ingestion service"
    echo "  test-stream  Test streaming producer"
    echo "  setup-kafka  Recreate Kafka topics and data"
    echo "  update       Update configuration from .env"
    echo "  help         Show this help message"
    echo ""
    print_mode_info
}

# Main script execution
case "$1" in
    "start")
        print_header
        check_dependencies
        start_services
        sleep 5
        check_status
        ;;
    "stop")
        print_header
        stop_services
        ;;
    "restart")
        print_header
        restart_services
        sleep 5
        check_status
        ;;
    "status")
        print_header
        check_status
        ;;
    "logs")
        print_header
        view_logs "$2"
        ;;
    "test-batch")
        print_header
        test_batch_ingestion
        ;;
    "test-stream")
        print_header
        test_streaming
        ;;
    "setup-kafka")
        print_header
        setup_kafka_topics
        ;;
    "update")
        print_header
        update_config
        ;;
    "help"|"")
        show_help
        ;;
    *)
        echo -e "${RED}Unknown command: $1${NC}"
        echo "Use '$0 help' for usage information."
        exit 1
        ;;
esac

echo -e "\n${GREEN}Script completed successfully!${NC}"