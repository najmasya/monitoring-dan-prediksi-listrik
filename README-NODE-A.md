# Node A - Hybrid Streaming dengan Open Meteo Multi-Location

## 🎯 **Architecture Overview**

Node A mengimplementasikan **hybrid data ingestion pipeline** dengan:

```
┌─────────────────────────────────────────────────────────┐
│                    NODE A - HYBRID                      │
├─────────────────────────────────────────────────────────┤
│  BATCH: Electricity Maps API                            │
│  • Data historis kelistrikan Indonesia (zone=ID)        │
│  • Service: batch-ingest (port 8081)                    │
│  • Trigger: Airflow DAG `dag_batch_ingestion`           │
│  • Output: MinIO Bronze Layer                           │
│                                                         │
│  STREAMING: Open Meteo Multi-Location                   │
│  • 4 kota besar Indonesia (Jakarta, Surabaya, Medan,    │
│    Makassar)                                            │
│  • Weather factors untuk demand adjustment              │
│  • Renewable energy potential calculation               │
│  • Kafka topics: weather_*, national_summary            │
└─────────────────────────────────────────────────────────┘
```

## 🚀 **Quick Start**

### 1. **Setup Environment**
```bash
# Clone repository
git clone https://github.com/najmasya/umkm-rag.git
cd umkm-rag

# Copy environment template
cp .env.example .env

# Edit .env dengan IP Tailscale
vim .env
```

### 2. **Configure .env (WAJIB)**
```bash
# TAILSCALE IPS (isi dengan IP masing-masing laptop)
NODE_A_TS_IP=100.xx.xx.xx      # Laptop 1 (Node A)
NODE_B_TS_IP=100.xx.xx.xx      # Laptop 2 (MinIO/Airflow)
NODE_D_TS_IP=100.xx.xx.xx      # Laptop 4 (Inference API)

# OPEN METEO MULTI-LOCATION
OPENMETEO_LAT_JAKARTA=-6.2088
OPENMETEO_LON_JAKARTA=106.8456
OPENMETEO_LAT_SURABAYA=-7.2575
OPENMETEO_LON_SURABAYA=112.7521
OPENMETEO_LAT_MEDAN=3.5952
OPENMETEO_LON_MEDAN=98.6722
OPENMETEO_LAT_MAKASSAR=-5.1477
OPENMETEO_LON_MAKASSAR=119.4327
WEATHER_POLL_INTERVAL=300      # 5 menit
```

### 3. **Start Node A**
```bash
# Gunakan script helper
chmod +x scripts/run-node-a.sh
./scripts/run-node-a.sh start

# Atau manual
cd deploy/node-a-ingest
docker-compose up -d
```

### 4. **Verify Services**
```bash
# Check status
./scripts/run-node-a.sh status

# Expected output:
# ✅ Kafka: healthy
# ✅ Producer: streaming Open Meteo (4 locations)
# ✅ Consumer: processing weather data
# ✅ Batch Ingest: ready on port 8081
```

## 📊 **Open Meteo Multi-Location Details**

### **4 Kota Representasi Nasional**

| Kota | Latitude | Longitude | Weight | Kontribusi Nasional |
|------|----------|-----------|--------|---------------------|
| Jakarta | -6.2088 | 106.8456 | 40% | Ibu kota, demand terbesar |
| Surabaya | -7.2575 | 112.7521 | 25% | Pusat industri Jawa Timur |
| Medan | 3.5952 | 98.6722 | 20% | Regional hub Sumatera |
| Makassar | -5.1477 | 119.4327 | 15% | Gateway Indonesia Timur |

### **Weather Parameters untuk Demand Forecasting**

| Parameter | Satuan | Pengaruh terhadap Demand |
|-----------|--------|--------------------------|
| `temperature_2m` | °C | +2-3% demand per °C > 28°C |
| `apparent_temperature` | °C | Suhu yang dirasa (lebih akurat) |
| `relative_humidity_2m` | % | Kelembaban ↑ → AC bekerja lebih berat |
| `shortwave_radiation` | W/m² | Indikator potensi solar generation |
| `cloud_cover` | % | Cloud ↑ → Solar potential ↓ |
| `wind_speed_10m` | km/h | Indikator potensi wind generation |

### **Weather Factor Calculation**
```
National Weather Factor = Σ(location_factor × location_weight)

Dimana:
location_factor = base × temp_factor × humidity_factor × cloud_factor
```

**Contoh Perhitungan:**
```
Jakarta: 32°C, 75% humidity, 40% cloud → factor 1.15 × weight 0.40 = 0.46
Surabaya: 31°C, 70% humidity, 30% cloud → factor 1.09 × weight 0.25 = 0.27
Medan: 29°C, 85% humidity, 60% cloud → factor 1.12 × weight 0.20 = 0.22
Makassar: 30°C, 80% humidity, 50% cloud → factor 1.10 × weight 0.15 = 0.17

NATIONAL FACTOR = 0.46 + 0.27 + 0.22 + 0.17 = 1.12
```

**Interpretasi:** Demand listrik meningkat **12%** karena kondisi cuaca.

## 🔧 **Main Commands**

### **Management Commands:**
```bash
# Start semua services
./scripts/run-node-a.sh start

# Stop services
./scripts/run-node-a.sh stop

# Restart services
./scripts/run-node-a.sh restart

# Check status
./scripts/run-node-a.sh status
```

### **Testing Commands:**
```bash
# Test batch ingestion
./scripts/run-node-a.sh test-batch

# Test streaming producer
./scripts/run-node-a.sh test-stream

# View logs
./scripts/run-node-a.sh logs producer
./scripts/run-node-a.sh logs all
```

### **Troubleshooting:**
```bash
# Recreate Kafka topics
./scripts/run-node-a.sh setup-kafka

# Update configuration
./scripts/run-node-a.sh update
```

## 📡 **Kafka Topics Structure**

### **Topics yang Diciptakan:**
```
weather_jakarta    - Weather data for Jakarta (3 partitions)
weather_surabaya   - Weather data for Surabaya (3 partitions)
weather_medan      - Weather data for Medan (3 partitions)
weather_makassar   - Weather data for Makassar (3 partitions)
national_summary   - National aggregated weather summary (1 partition)
demand             - Enhanced demand with weather factor (3 partitions)
generation         - Generation mix data (3 partitions)
fuel_generation    - Fuel generation details (3 partitions)
dlq                - Dead Letter Queue for invalid messages (1 partition)
```

### **Message Format Example:**
```json
{
  "event_id": "weather:jakarta:1741795200000",
  "event_time": "2025-03-12T14:00:00Z",
  "source": "open_meteo_multilocation",
  "data": {
    "location": "jakarta",
    "temperature_2m": 32.5,
    "apparent_temperature": 35.2,
    "relative_humidity_2m": 75.0,
    "weather_factor": 1.15,
    "solar_potential": 0.65,
    "wind_potential": 0.32,
    "national_weight": 0.40,
    "demand_impact": "+15%"
  }
}
```

## 🎯 **Integration Points**

### **1. Dengan Node B (MinIO/Airflow):**
```bash
# Batch ingestion triggered by Airflow
POST http://{NODE_A_TS_IP}:8081/run
Header: X-Token: {JOB_RUNNER_TOKEN}
Body: {"dataset": "all", "start_date": "2024-01-01", "end_date": "2024-01-07"}

# MinIO storage for streaming data
Bucket: lake/bronze/streaming/{date}/{location}/
```

### **2. Dengan Node D (Inference API):**
```bash
# Real-time prediction call from consumer
POST http://{NODE_D_TS_IP}:8000/predict
Body: {
  "timestamp": "2024-03-12T14:00:00Z",
  "weather_factor": 1.12,
  "locations": ["jakarta", "surabaya", "medan", "makassar"]
}
```

## 📈 **Monitoring & Metrics**

### **Key Performance Indicators:**
```bash
# Check streaming metrics
curl http://localhost:8081/metrics

# Expected response:
{
  "streaming": {
    "weather_fetch_success_rate": 0.985,
    "avg_fetch_latency_ms": 450,
    "current_national_factor": 1.12,
    "renewable_potential": 0.87
  },
  "batch": {
    "last_batch_time": "2024-01-15T14:30:00Z",
    "last_batch_records": 36320
  },
  "system": {
    "kafka_consumer_lag": 0,
    "dlq_messages": 2
  }
}
```

### **Health Checks:**
```bash
# Batch service health
curl http://localhost:8081/health
# Response: {"status": "ok", "service": "batch_ingest"}

# Producer health (via healthy file)
docker exec node-a-ingest-producer-1 test -f /tmp/healthy

# Consumer health
docker exec node-a-ingest-consumer-1 test -f /tmp/healthy
```

## 🐛 **Troubleshooting Guide**

### **Common Issues:**

1. **Kafka Connection Failed**
   ```bash
   # Check Tailscale IPs in .env
   echo $NODE_A_TS_IP $NODE_B_TS_IP $NODE_D_TS_IP
   
   # Restart Kafka
   ./scripts/run-node-a.sh setup-kafka
   ```

2. **Open Meteo API Timeout**
   ```bash
   # Increase poll interval in .env
   WEATHER_POLL_INTERVAL=600  # 10 menit
   ./scripts/run-node-a.sh update
   ```

3. **High DLQ Messages**
   ```bash
   # Check DLQ messages
   docker exec node-a-ingest-kafka-1 \
     /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic dlq --from-beginning --max-messages 5
   
   # Common causes: invalid schema, inference API down
   ```

### **Diagnostic Commands:**
```bash
# Check all containers
docker ps --filter "name=node-a"

# Check Kafka topics
docker exec node-a-ingest-kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Check service logs
docker logs node-a-ingest-producer-1 --tail 20
docker logs node-a-ingest-consumer-1 --tail 20
```

## 🎮 **Demo Scenarios**

### **Scenario 1: Normal Operation**
```bash
# 1. Start services
./scripts/run-node-a.sh start

# 2. Verify streaming is working
./scripts/run-node-a.sh test-stream

# 3. Check weather data in Kafka
docker exec node-a-ingest-kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic weather_jakarta --from-beginning --max-messages 1

# Expected: Weather data for Jakarta with temperature and factor
```

### **Scenario 2: Batch Ingestion Test**
```bash
# 1. Test batch service
./scripts/run-node-a.sh test-batch

# 2. Check MinIO for batch data (from Node B)
docker exec node-b-medallion-minio-1 \
  mc ls lake/bronze/batch/

# Expected: Parquet files with historical electricity data
```

### **Scenario 3: End-to-End Pipeline**
```bash
# 1. Start all 4 nodes (B → C → D → A)
make up NODE=b
make up NODE=c  
make up NODE=d
make up NODE=a

# 2. Run Airflow DAG for batch ingestion
#    (Access Airflow UI: http://{NODE_B_TS_IP}:8080)

# 3. Monitor streaming in real-time
./scripts/run-node-a.sh logs producer

# 4. Check predictions from Node D
curl http://{NODE_D_TS_IP}:8000/health
```

## 📚 **Documentation References**

1. **Open Meteo API**: https://open-meteo.com/en/docs
2. **Electricity Maps API**: https://api.electricitymaps.com/
3. **Kafka Documentation**: https://kafka.apache.org/documentation/
4. **Tailscale Setup**: `docs/02-tailscale.md`
5. **Full Node A Guide**: `docs/node-a-hybrid-streaming-guide.md`

## 🏁 **Summary**

**Node A berhasil mengimplementasikan:**
- ✅ **Batch ingestion** dari Electricity Maps untuk data historis
- ✅ **Multi-location streaming** dari Open Meteo (4 kota Indonesia)
- ✅ **Weather factor calculation** untuk demand adjustment
- ✅ **Renewable energy potential** estimation
- ✅ **Kafka integration** dengan partitioned topics
- ✅ **End-to-end data flow** ke downstream systems

**Value Proposition:**
- **Realistic simulation** dengan data cuaca real-time
- **National representation** dengan weighted contributions
- **Enhanced forecasting** dengan weather context
- **Scalable architecture** untuk future expansions

---

**Status**: Production Ready  
**Last Updated**: March 12, 2025  
**Maintainer**: Node A Team - Hybrid Data Ingestion