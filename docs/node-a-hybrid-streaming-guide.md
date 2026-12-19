# Node A - Hybrid Streaming dengan Open Meteo Multi-Location

## 📋 Overview

Node A bertanggung jawab untuk **hybrid data ingestion** dengan pendekatan:
- **BATCH**: Electricity Maps API untuk data historis kelistrikan Indonesia (zone=ID)
- **STREAMING**: Open Meteo API multi-location untuk data cuaca real-time 4 kota besar Indonesia

## 🏗️ Arsitektur Node A

```
NODE A - HYBRID INGESTION PIPELINE
├── BATCH INGESTION (Electricity Maps)
│   ├── Service: batch-ingest (Port 8081)
│   ├── Trigger: Airflow DAG `dag_batch_ingestion`
│   └── Output: MinIO Bronze Layer (bucket: lake/bronze/)
├── STREAMING PRODUCER (Open Meteo Multi-Location)
│   ├── Topics: weather_jakarta, weather_surabaya, weather_medan, weather_makassar
│   ├── Interval: Polling setiap 1-5 menit
│   └── Enhancement: Weather factor untuk demand adjustment
├── KAFKA CLUSTER
│   ├── Bootstrap: kafka:9092 (internal), {NODE_A_TS_IP}:29092 (external)
│   ├── Topics: demand, generation, fuel_generation, weather_*
│   └── Partitions: 3 partitions per topic
└── CONSUMER
    ├── Validation: Schema validation dengan contract.py
    ├── Storage: MinIO Bronze untuk streaming data
    ├── Inference: POST /predict ke Node D
    └── DLQ: Dead Letter Queue untuk data invalid
```

## 🔧 Konfigurasi Environment

### File `.env` untuk Node A:

```bash
# ==============================================
# KAFKA CONFIGURATION
# ==============================================
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC_DEMAND=demand
KAFKA_TOPIC_GENERATION=generation
KAFKA_TOPIC_FUEL_GENERATION=fuel_generation
KAFKA_TOPIC_DLQ=dlq
KAFKA_CONSUMER_GROUP=grid-consumer-node-a
ALLOWED_LATENESS_MINUTES=180

# ==============================================
# ELECTRICITY MAPS (BATCH ONLY)
# ==============================================
ELECTRICITY_MAPS_API_KEY=your_api_key_here
ELECTRICITY_MAPS_BASE_URL=https://api.electricitymaps.com/v4
ELECTRICITY_MAPS_ZONE=ID
INGESTION_MODE=batch  # Hanya batch, no replay

# ==============================================
# OPEN METEO MULTI-LOCATION (STREAMING)
# ==============================================
# Jakarta - Pusat Nasional
OPENMETEO_LAT_JAKARTA=-6.2088
OPENMETEO_LON_JAKARTA=106.8456

# Surabaya - Jawa Timur
OPENMETEO_LAT_SURABAYA=-7.2575
OPENMETEO_LON_SURABAYA=112.7521

# Medan - Sumatera
OPENMETEO_LAT_MEDAN=3.5952
OPENMETEO_LON_MEDAN=98.6722

# Makassar - Sulawesi
OPENMETEO_LAT_MAKASSAR=-5.1477
OPENMETEO_LON_MAKASSAR=119.4327

OPENMETEO_TIMEZONE=Asia/Jakarta
WEATHER_POLL_INTERVAL=300  # 5 menit (300 detik)
WEATHER_TOPIC_PREFIX=weather_

# ==============================================
# MINIO CONFIGURATION
# ==============================================
MINIO_ENDPOINT=http://{NODE_B_TS_IP}:9000
MINIO_APP_ACCESS_KEY=pipeline
MINIO_APP_SECRET_KEY=change-me-min-8-chars
LAKE_BUCKET=lake
BRONZE_PREFIX=bronze/electricity_maps

# ==============================================
# INFERENCE API (Node D)
# ==============================================
INFERENCE_URL=http://{NODE_D_TS_IP}:8000
JOB_RUNNER_TOKEN=dev-secret-token-123456

# ==============================================
# TAILSCALE IPS (WAJIB DIISI)
# ==============================================
NODE_A_TS_IP=100.xx.xx.xx      # IP Tailscale Laptop 1
NODE_B_TS_IP=100.xx.xx.xx      # IP Tailscale Laptop 2 (MinIO/Airflow)
NODE_D_TS_IP=100.xx.xx.xx      # IP Tailscale Laptop 4 (Inference API)
```

## 🚀 Menjalankan Node A

### 1. Persiapan Awal

```bash
# Clone repository
git clone https://github.com/najmasya/umkm-rag.git
cd umkm-rag

# Copy environment template
cp .env.example .env

# Edit .env dengan konfigurasi di atas
# ISI SEMUA NODE_*_TS_IP dengan IP Tailscale masing-masing laptop
```

### 2. Start Services Node A

```bash
# Jalankan semua service Node A
make up NODE=a

# Atau manual dengan Docker Compose
cd deploy/node-a-ingest
docker-compose up -d
```

### 3. Verifikasi Services

```bash
# Cek status semua container
make ps NODE=a

# Cek logs
make logs NODE=a

# Test koneksi jaringan
make check-net NODE=a
```

### Expected Output:
```
✅ Kafka: healthy (port 9092)
✅ Producer: healthy (streaming Open Meteo)
✅ Consumer: healthy (processing Kafka topics)
✅ Batch Ingest: healthy (port 8081)
```

## 📡 Open Meteo Multi-Location Implementation

### Struktur Data 4 Kota Indonesia:

```python
# services/producer/app/openmeteo_multilocation.py
INDONESIA_LOCATIONS = {
    "jakarta": {
        "name": "Jakarta",
        "latitude": -6.2088,
        "longitude": 106.8456,
        "weight": 0.40,  # 40% kontribusi nasional
        "timezone": "Asia/Jakarta"
    },
    "surabaya": {
        "name": "Surabaya",
        "latitude": -7.2575,
        "longitude": 112.7521,
        "weight": 0.25,  # 25% kontribusi nasional
        "timezone": "Asia/Jakarta"
    },
    "medan": {
        "name": "Medan",
        "latitude": 3.5952,
        "longitude": 98.6722,
        "weight": 0.20,  # 20% kontribusi nasional
        "timezone": "Asia/Jakarta"
    },
    "makassar": {
        "name": "Makassar",
        "latitude": -5.1477,
        "longitude": 119.4327,
        "weight": 0.15,  # 15% kontribusi nasional
        "timezone": "Asia/Jakarta"
    }
}
```

### Weather Parameters untuk Demand Forecasting:

| Parameter | Satuan | Pengaruh terhadap Demand Listrik |
|-----------|--------|----------------------------------|
| `temperature_2m` | °C | Suhu ↑ 1°C → Demand ↑ 2-3% (AC) |
| `apparent_temperature` | °C | Suhu yang dirasa lebih akurat |
| `relative_humidity_2m` | % | Kelembaban ↑ → AC bekerja lebih berat |
| `shortwave_radiation` | W/m² | Indikator potensi solar generation |
| `cloud_cover` | % | Cloud ↑ → Solar potential ↓ |
| `wind_speed_10m` | km/h | Indikator potensi wind generation |
| `precipitation` | mm | Hujan → Aktivitas indoor ↑ |

### Enhanced Weather Event:

```json
{
  "event_id": "weather:jakarta:1741795200000",
  "event_time": "2025-03-12T14:00:00Z",
  "source": "open_meteo",
  "stream_type": "weather_telemetry",
  "data": {
    "location": "jakarta",
    "latitude": -6.2088,
    "longitude": 106.8456,
    "timestamp": "2025-03-12T14:00:00Z",
    "temperature_2m": 32.5,
    "apparent_temperature": 35.2,
    "relative_humidity_2m": 75.0,
    "shortwave_radiation": 450.5,
    "cloud_cover": 40.0,
    "wind_speed_10m": 12.3,
    "precipitation": 0.0,
    "weather_code": 1,
    "is_day": true,
    "weather_factor": 1.15,
    "national_weight": 0.40
  }
}
```

## 🔄 Alur Data End-to-End Node A

### 1. **Batch Ingestion Flow** (Electricity Maps)

```
[Trigger] → [Service] → [Processing] → [Storage]
    ↓           ↓           ↓           ↓
 Airflow    batch-      Historical   MinIO
   DAG      ingest      Data Fetch   Bronze
   │          │             │           │
   │          │ 1. Health Check         │
   │          │ 2. API Call             │
   │          │ 3. Validation           │
   │          │ 4. Parquet Convert      │
   │          │ 5. MinIO Upload         │
   │          │ 6. Manifest Creation    │
   └──────────┴─────────────────────────┘
```

**Endpoint Batch Ingest:**
- `GET /health` - Health check service
- `POST /run` - Trigger batch ingestion
  ```bash
  curl -X POST http://{NODE_A_TS_IP}:8081/run \
    -H "X-Token: dev-secret-token-123456" \
    -H "Content-Type: application/json" \
    -d '{
      "dataset": "all",
      "start_date": "2024-01-01",
      "end_date": "2024-01-07"
    }'
  ```

### 2. **Streaming Flow** (Open Meteo Multi-Location)

```
[Open Meteo API] → [Multi-Location Fetcher] → [Kafka Producer] → [Kafka Topics]
       ↓                     ↓                     ↓                  ↓
    Weather Data        4 Cities Parallel     Topic per City      Partitioned
       │                     │                     │                  │
       │ 1. Single API Call  │ 2. Aggregate        │ 3. Schema        │ 4. Consumer
       │    (multi-location) │    National         │    Validation    │    Processing
       │                     │    Weather Factor   │                  │
       └─────────────────────┴─────────────────────┴──────────────────┘
```

**Kafka Topics Structure:**
```
weather_jakarta     (Partitions: 3) - Jakarta weather data
weather_surabaya    (Partitions: 3) - Surabaya weather data  
weather_medan       (Partitions: 3) - Medan weather data
weather_makassar    (Partitions: 3) - Makassar weather data
demand              (Partitions: 3) - Enhanced demand dengan weather factor
dlq                 (Partitions: 1) - Dead Letter Queue
```

### 3. **Consumer Processing Flow**

```
[Kafka Consumer] → [Validation] → [Enhancement] → [Storage/Inference]
       ↓                ↓              ↓                 ↓
   Read Topics    Schema Check    Add Weather    MinIO + API Call
       │                │              │                 │
       │ 1. Subscribe   │ 2. Contract  │ 3. National     │ 4. Bronze Write
       │    to topics   │    Validation│    Aggregation  │ 5. Inference Call
       │                │              │                 │ 6. DLQ if failed
       └────────────────┴──────────────┴─────────────────┘
```

## 📊 Weather Factor Calculation

### Formula Weather Factor Nasional:

```python
def calculate_national_weather_factor(weather_data: Dict) -> float:
    """
    Calculate national weather impact factor for electricity demand.
    
    Formula:
    National Factor = Σ(location_factor × location_weight)
    
    Where location_factor = base × temp_factor × humidity_factor × cloud_factor
    """
    national_factor = 0.0
    
    for location, data in weather_data.items():
        # Base factor from temperature
        temp = data["temperature_2m"]
        if temp < 22:
            temp_factor = 1.0 + (22 - temp) * 0.02  # Cold: +2% per °C below 22
        elif temp > 28:
            temp_factor = 1.0 + (temp - 28) * 0.03  # Hot: +3% per °C above 28
        else:
            temp_factor = 1.0  # Comfort zone
            
        # Humidity factor
        humidity = data["relative_humidity_2m"]
        if humidity > 80:
            humidity_factor = 1.0 + (humidity - 80) * 0.001  # +0.1% per % above 80
        else:
            humidity_factor = 1.0
            
        # Cloud cover factor (affects solar, increases lighting)
        cloud = data["cloud_cover"]
        cloud_factor = 1.0 + (cloud / 100) * 0.1  # +10% at 100% cloud cover
        
        # Combined location factor
        location_factor = temp_factor * humidity_factor * cloud_factor
        
        # Weighted contribution to national factor
        national_factor += location_factor * LOCATION_WEIGHTS[location]
    
    return national_factor
```

### Contoh Perhitungan:

| Kota | Temperature | Humidity | Cloud | Factor | Weight | Contribution |
|------|------------|----------|-------|--------|--------|--------------|
| Jakarta | 32°C | 75% | 40% | 1.15 | 0.40 | 0.46 |
| Surabaya | 31°C | 70% | 30% | 1.09 | 0.25 | 0.27 |
| Medan | 29°C | 85% | 60% | 1.12 | 0.20 | 0.22 |
| Makassar | 30°C | 80% | 50% | 1.10 | 0.15 | 0.17 |
| **National Factor** | | | | | | **1.12** |

**Interpretasi:** Weather factor 1.12 = Demand listrik meningkat 12% karena kondisi cuaca.

## 🧪 Testing & Verification

### 1. Test Kafka Cluster

```bash
# Cek Kafka topics
docker exec -it node-a-ingest-kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list

# Expected output:
# demand
# generation
# fuel_generation
# weather_jakarta
# weather_surabaya
# weather_medan
# weather_makassar
# dlq
```

### 2. Test Producer Streaming

```bash
# Jalankan producer dalam test mode (10 records)
docker exec -it node-a-ingest-producer-1 \
  python -m app.multilocation_producer \
  --test \
  --limit 10 \
  --interval 30

# Expected output:
# [INFO] Starting Open Meteo Multi-Location Producer
# [INFO] Fetching weather for 4 locations...
# [INFO] Published weather_jakarta: temp=32.5°C, factor=1.15
# [INFO] Published weather_surabaya: temp=31.2°C, factor=1.09
# [INFO] Published weather_medan: temp=29.8°C, factor=1.12
# [INFO] Published weather_makassar: temp=30.5°C, factor=1.10
# [INFO] National weather factor: 1.12
# [INFO] Published enhanced demand with weather context
```

### 3. Test Batch Ingestion

```bash
# Test health endpoint
curl http://localhost:8081/health

# Expected: {"status":"ok","service":"batch_ingest"}

# Test batch run (simulated)
curl -X POST http://localhost:8081/run \
  -H "X-Token: dev-secret-token-123456" \
  -H "Content-Type: application/json" \
  -d '{"dataset":"test","simulate":true}'

# Expected: {"status":"success","message":"Batch ingestion simulated"}
```

### 4. Test Consumer Processing

```bash
# Cek consumer logs
docker logs node-a-ingest-consumer-1 --tail 20

# Expected output patterns:
# [INFO] Subscribed to topics: ['demand', 'weather_*']
# [INFO] Processing weather_jakarta event...
# [INFO] Enhanced demand with weather factor: 1.12
# [INFO] Stored to MinIO: s3://lake/bronze/streaming/...
# [INFO] Inference API call successful
```

## 📈 Monitoring & Metrics

### Key Performance Indicators (KPIs):

1. **Streaming KPIs:**
   - `weather_fetch_success_rate`: % successful API calls to Open Meteo
   - `weather_fetch_latency_ms`: Average latency per location
   - `kafka_produce_rate`: Records/second to Kafka
   - `national_weather_factor`: Current aggregated weather factor

2. **Batch KPIs:**
   - `batch_success_rate`: % successful batch runs
   - `batch_processing_time`: Average time per batch
   - `data_volume_ingested`: MB/records ingested

3. **System KPIs:**
   - `consumer_lag_seconds`: Kafka consumer lag
   - `dlq_count`: Messages in Dead Letter Queue
   - `minio_write_success`: % successful MinIO writes

### Monitoring Dashboard:

```python
# Example monitoring endpoint
@app.get("/metrics")
def get_metrics():
    return {
        "streaming": {
            "weather_fetch_success_rate": 0.985,
            "avg_fetch_latency_ms": 450,
            "kafka_produce_rate": 50,
            "current_weather_factor": 1.12,
            "active_locations": ["jakarta", "surabaya", "medan", "makassar"]
        },
        "batch": {
            "last_batch_time": "2024-01-15T14:30:00Z",
            "last_batch_records": 36320,
            "batch_success_rate": 1.0
        },
        "system": {
            "kafka_consumer_lag": 0,
            "dlq_messages": 2,
            "minio_connection": "healthy"
        }
    }
```

## 🐛 Troubleshooting

### Common Issues & Solutions:

1. **Open Meteo API Timeout**
   ```
   Issue: Weather fetching failing with timeout
   Solution: Increase WEATHER_POLL_INTERVAL to 300+ seconds
   ```

2. **Kafka Connection Issues**
   ```
   Issue: Producer cannot connect to Kafka
   Solution: 
   1. Verify NODE_A_TS_IP in .env
   2. Check Tailscale connection: tailscale status
   3. Restart Kafka: docker-compose restart kafka
   ```

3. **MinIO Write Failures**
   ```
   Issue: Consumer cannot write to MinIO
   Solution:
   1. Verify NODE_B_TS_IP (MinIO node)
   2. Check MinIO credentials in .env
   3. Test MinIO connection: curl http://{NODE_B_TS_IP}:9000/minio/health/live
   ```

4. **High DLQ Count**
   ```
   Issue: Many messages in Dead Letter Queue
   Solution:
   1. Check schema validation errors
   2. Verify contract.py matches Open Meteo response format
   3. Check inference API availability
   ```

### Diagnostic Commands:

```bash
# Check all container status
docker-compose -f deploy/node-a-ingest/docker-compose.yml ps

# Check Kafka topics and messages
docker exec node-a-ingest-kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic weather_jakarta \
  --from-beginning \
  --max-messages 5

# Check MinIO bucket contents (via Node B)
docker exec node-b-medallion-minio-1 \
  mc ls lake/bronze/streaming/

# Check system resources
docker stats node-a-ingest-producer-1 node-a-ingest-consumer-1
```

## 🔄 Integration dengan Node Lain

### 1. **Node B (Medallion/Orchestration)**
- **Airflow DAG**: `dag_batch_ingestion` triggers batch service
- **MinIO**: Bronze storage for both batch and streaming data
- **Data Quality**: Weather data validation in Silver layer

### 2. **Node C (Training)**
- **Feature Engineering**: Weather factors as input features
- **Model Training**: Train with weather-enhanced demand data
- **MLflow**: Log weather impact on model performance

### 3. **Node D (Serving)**
- **Inference API**: Real-time predictions with weather context
- **Dashboard**: Display national weather factor and impact
- **Alerting**: Weather-based demand alerts

## 📝 Best Practices

### 1. **Weather Data Management**
- Cache weather responses for 5 minutes to respect API limits
- Implement exponential backoff for API failures
- Validate weather data ranges (e.g., temperature -50 to 60°C)

### 2. **Kafka Configuration**
- Use 3 partitions for load balancing
- Set appropriate retention periods (7 days for weather data)
- Monitor consumer lag regularly

### 3. **Error Handling**
- DLQ for all invalid messages
- Retry logic with circuit breaker pattern
- Comprehensive logging with correlation IDs

### 4. **Performance Optimization**
- Parallel fetching of 4 locations
- Batch writes to MinIO
- Connection pooling for HTTP clients

## 🚨 Emergency Procedures

### 1. **Service Outage**
```bash
# Restart all Node A services
make down NODE=a && make up NODE=a

# Or restart specific service
docker-compose -f deploy/node-a-ingest/docker-compose.yml restart producer
```

### 2. **Data Corruption**
```bash
# Clear Kafka topics (careful!)
docker exec node-a-ingest-kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --delete --topic weather_*

# Recreate topics
docker-compose -f deploy/node-a-ingest/docker-compose.yml restart kafka-init
```

### 3. **Configuration Changes**
```bash
# Update .env file
vim .env

# Recreate containers with new env
docker-compose -f deploy/node-a-ingest/docker-compose.yml down
docker-compose -f deploy/node-a-ingest/docker-compose.yml up -d
```

## 📚 References

1. **Open Meteo API Documentation**: https://open-meteo.com/en/docs
2. **Electricity Maps API**: https://api.electricitymaps.com/
3. **Kafka Documentation**: https://kafka.apache.org/documentation/
4. **MinIO Documentation**: https://min.io/docs/minio/linux/index.html
5. **Tailscale Documentation**: https://tailscale.com/kb/

---

**Last Updated**: March 12, 2025  
**Version**: 2.0 (Hybrid with Open Meteo Multi-Location)  
**Maintainer**: Node A Team - Electricity & Weather Data Ingestion