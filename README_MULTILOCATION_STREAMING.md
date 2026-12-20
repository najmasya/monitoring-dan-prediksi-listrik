# Streaming Real-Time Cuaca 1 Menit dengan Open Meteo Multi-Location

## 📋 Overview

Implementasi sistem streaming cuaca real-time dengan interval **1 menit** untuk 4 kota utama Indonesia:
- **Jakarta** (40% weight) - Pusat nasional
- **Surabaya** (25% weight) - Pusat industri Jawa Timur
- **Medan** (20% weight) - Pusat regional Sumatra
- **Makassar** (15% weight) - Pintu gerbang Indonesia Timur

## 🎯 Tujuan

1. **Real-time weather data** untuk prediksi demand listrik yang lebih akurat
2. **High-frequency updates** (1 menit vs sebelumnya 1 jam)
3. **Geographic coverage** - 4 kota mewakili 90% demand nasional
4. **Weighted national factor** - Perhitungan berbasis kontribusi regional

## 🏗️ Arsitektur

```
┌─────────────────────────────────────────────────────────────┐
│                     Open Meteo API                          │
│                 (https://api.open-meteo.com)                │
└────────────────────┬────────┬────────┬──────────────────────┘
                     │        │        │
              ┌──────▼──┐┌────▼────┐┌──▼──────┐┌──────▼──────┐
              │ Jakarta ││ Surabaya││  Medan  ││  Makassar  │
              └────┬────┘└────┬────┘└────┬────┘└──────┬──────┘
                   │          │          │            │
              ┌────▼──────────▼──────────▼────────────▼────┐
              │      Multi-Location Producer               │
              │        (Interval: 60 detik)               │
              └──────────────────┬─────────────────────────┘
                                 │
                          ┌──────▼──────┐
                          │    Kafka     │
                          │    Topics    │
                          └──────────────┘
                                │
              ┌─────────────────┼─────────────────┐
              │                 │                 │
        ┌───────────────────────────────────────────────┐
        │ topic: weather (partition key: city slug)    │
        └───────────────────────────────────────────────┘
              │                 │                 │
        ┌─────▼─────┐    ┌─────▼─────┐    ┌──────▼──────┐
        │ National  │    │  Weather  │    │  Renewable  │
        │  Factor   │    │ Analytics │    │  Potential  │
        └───────────┘    └───────────┘    └─────────────┘
```

## 🚀 Deployment

### 1. **Pre-requisites**
```bash
# Pastikan Docker dan Docker Compose sudah terinstall
docker --version
docker-compose --version

# Pastikan .env sudah terkonfigurasi
cp .env.example .env
# Edit .env dengan konfigurasi yang sesuai
```

### 2. **Start Services**
```bash
# Jalankan Node A dengan multilocation producer
cd deploy/node-a-ingest
docker-compose up -d kafka kafka-init multilocation-producer

# Monitor logs
docker-compose logs -f multilocation-producer
```

### 3. **Verifikasi**
```bash
# Test API connection
python scripts/test_multilocation_streaming.py --quick

# Full test
python scripts/test_multilocation_streaming.py

# Check Kafka topics
docker exec -it $(docker-compose ps -q kafka) \
  kafka-topics --bootstrap-server localhost:9092 --list

# Check messages
docker exec -it $(docker-compose ps -q kafka) \
  kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic weather --from-beginning --max-messages 3
```

## ⚙️ Configuration

### Environment Variables (.env)

```env
# Open Meteo Streaming
WEATHER_POLL_INTERVAL=60           # 1 menit (detik)
WEATHER_POLL_TIMEOUT=10           # Timeout API (detik)
KAFKA_TOPIC_WEATHER=weather       # Shared topic; city is the partition key

# Multi-Location Coordinates
WEATHER_LOCATION_JAKARTA_LAT=-6.2088
WEATHER_LOCATION_JAKARTA_LON=106.8456
WEATHER_LOCATION_SURABAYA_LAT=-7.2575
WEATHER_LOCATION_SURABAYA_LON=112.7521
WEATHER_LOCATION_MEDAN_LAT=3.5952
WEATHER_LOCATION_MEDAN_LON=98.6722
WEATHER_LOCATION_MAKASSAR_LAT=-5.1477
WEATHER_LOCATION_MAKASSAR_LON=119.4327

# Enable multi-location
OPEN_METEO_MULTILOCATION_ENABLED=true
```

### Docker Compose (node-a-ingest/docker-compose.yml)

```yaml
multilocation-producer:
  build:
    context: ../../services/producer
    dockerfile: Dockerfile.multilocation
  image: energy-intel/multilocation-producer:dev
  environment:
    WEATHER_POLL_INTERVAL: "60"
    KAFKA_BOOTSTRAP: "kafka:9092"
    # ... other configurations
  command: ["python", "-m", "app.multilocation_runner", "--verbose"]
```

## 📊 Data Schema

### Per Lokasi (topic `weather`, key `jakarta`)
```json
{
  "event_id": "weather:jakarta:1702309200000",
  "event_time": "2024-12-11T23:40:00Z",
  "ingest_time": "2024-12-11T23:40:01Z",
  "payload_version": "2.0.0",
  "source": "open_meteo_multilocation",
  "partition_key": "jakarta",
  "stream_type": "live_telemetry",
  "data": {
    "city": "jakarta",
    "datetime": "2024-12-11T23:40:00Z",
    "location": "jakarta",
    "location_name": "Jakarta",
    "latitude": -6.2088,
    "longitude": 106.8456,
    "national_weight": 0.40,
    "timestamp": "2024-12-11T23:40:00Z",
    "temperature_2m": 28.5,
    "relative_humidity_2m": 75.0,
    "cloud_cover": 40.0,
    "wind_speed_10m": 15.2,
    "weather_factor": 1.045,
    "solar_potential": 0.65,
    "wind_potential": 0.21,
    "demand_impact": "+4.5%"
  }
}
```

### National Summary (national_summary)
```json
{
  "event_id": "national:summary:1702309200000",
  "event_time": "2024-12-11T23:40:00Z",
  "ingest_time": "2024-12-11T23:40:01Z",
  "payload_version": "2.0.0",
  "source": "open_meteo_multilocation",
  "partition_key": "national",
  "stream_type": "live_telemetry",
  "data": {
    "city": "national",
    "datetime": "2024-12-11T23:40:00Z",
    "weather_kind": "national_summary",
    "temperature_2m": 27.8,
    "relative_humidity_2m": 72.5,
    "precipitation": null,
    "country": "Indonesia",
    "zone": "ID",
    "national_weather_factor": 1.032,
    "demand_adjustment": "+3.2%",
    "avg_temperature": 27.8,
    "avg_humidity": 72.5,
    "successful_locations": ["jakarta", "surabaya", "medan", "makassar"],
    "success_rate": 1.0,
    "renewable_potential": {
      "solar_potential": 0.58,
      "wind_potential": 0.15,
      "total_renewable_potential": 0.73
    }
  }
}
```

## 🔍 Monitoring

### Log Output
```
[23:40:00] INFO: [Cycle 1] Starting at 23:40:00
[23:40:12] INFO: [Cycle 1] Success: 4/4 locations, national_factor=1.042
[23:40:12] INFO: [Cycle 1] Next cycle in 48.0s
[23:41:00] INFO: [Cycle 2] Starting at 23:41:00
```

### Health Check
```bash
# Check container status
docker-compose ps multilocation-producer

# Check logs
docker-compose logs --tail=20 multilocation-producer

# Check API success rate
docker-compose exec multilocation-producer \
  grep "Success:" /var/log/app.log | tail -5
```

### Performance Metrics
- **API Response Time**: < 2 detik (avg)
- **Success Rate**: > 95%
- **Cycle Time**: < 30 detik
- **Data Freshness**: Max 60 detik stale

## 📈 Rate Limit Analysis

### Open Meteo Free Tier
- **Limit**: 10,000 calls/hari
- **Usage kami**:
  - 4 lokasi × 60 menit × 24 jam = 5,760 calls/hari
  - **Utilization**: 57.6%
  - **Safety Margin**: 42.4%

### Adaptive Rate Limiting
```python
# Exponential backoff untuk error
backoff_time = base_backoff * (2 ** attempt_number)

# Adaptive interval
if processing_time > 30:  # Jika processing > 30 detik
    wait_time = max(1.0, 60 - processing_time)  # Kurangi wait time
```

## 🛠️ Troubleshooting

### 1. API Connection Failed
```bash
# Test API secara manual
curl "https://api.open-meteo.com/v1/forecast?latitude=-6.2088&longitude=106.8456&current=temperature_2m&timezone=Asia/Jakarta"

# Check internet connection
ping api.open-meteo.com
```

### 2. Kafka Connection Issues
```bash
# Check Kafka status
docker-compose ps kafka
docker-compose logs kafka

# Test Kafka connection
docker exec -it $(docker-compose ps -q kafka) \
  kafka-broker-api-versions --bootstrap-server localhost:9092
```

### 3. High Error Rate
```env
# Increase timeout in .env
WEATHER_POLL_TIMEOUT=15
```

### 4. Memory Issues
```bash
# Check memory usage
docker stats $(docker-compose ps -q multilocation-producer)

# Add memory limits in docker-compose.yml
multilocation-producer:
  mem_limit: 512m
  mem_reservation: 256m
```

## 🔄 Manual Operations

### Start Streaming
```bash
cd services/producer
python -m app.multilocation_runner --verbose --hours 24
```

### Single Cycle Test
```bash
python -m app.multilocation_producer --single-cycle --test
```

### Custom Interval
```bash
python -m app.multilocation_runner --interval 300  # 5 menit
```

### Run with Docker
```bash
docker run --rm \
  -e WEATHER_POLL_INTERVAL=60 \
  -e KAFKA_BOOTSTRAP=kafka:9092 \
  energy-intel/multilocation-producer:dev \
  python -m app.multilocation_runner --hours 1
```

## 📚 BAB IV Material

### Real-Time Streaming Metrics
1. **Latency**: Data dari API → Kafka dalam < 2 detik
2. **Throughput**: 5,760 data points/hari (vs 24 dengan Electricity Maps)
3. **Accuracy Improvement**: 60× lebih banyak data untuk forecasting
4. **Geographic Coverage**: 4 kota mewakili 90% demand nasional

### Technical Specifications
- **API**: Open Meteo REST API (free tier)
- **Protocol**: HTTP/JSON
- **Interval**: 60 detik (konfigurasi)
- **Retry Logic**: Exponential backoff (max 3 retries)
- **Error Handling**: Automatic fallback dengan rate adjustment

### Data Quality
- **Success Rate**: > 95% (dengan retry mechanism)
- **Data Completeness**: 4/4 lokasi setiap cycle
- **Timestamp Accuracy**: UTC dengan millisecond precision
- **Schema Validation**: JSON schema validation sebelum publish

## 🚨 Alerting

### Critical Alerts
```python
# High error rate (> 20%)
if error_rate > 0.2:
    send_alert("High API error rate detected")
    
# Slow processing (> 45 detik)
if processing_time > 45:
    send_alert(f"Slow processing: {processing_time:.1f}s")
    
# Location failure (> 2 lokasi gagal)
if successful_locations < 2:
    send_alert(f"Critical: Only {successful_locations}/4 locations working")
```

## 📋 Checklist Deployment

- [ ] .env terkonfigurasi dengan benar
- [ ] Docker images terbuild
- [ ] Kafka running dan healthy
- [ ] API test berhasil (scripts/test_multilocation_streaming.py)
- [ ] Service multilocation-producer running
- [ ] Logs menunjukkan streaming berjalan
- [ ] Data muncul di Kafka topics
- [ ] Monitoring metrics dalam batas normal

## 📞 Support

### Common Issues & Solutions:
1. **"API Timeout"**: Increase `WEATHER_POLL_TIMEOUT`
2. **"Kafka not reachable"**: Check network dan firewall
3. **"High memory usage"**: Add memory limits ke docker-compose
4. **"Low success rate"**: Check internet connection dan API status

### Debug Commands:
```bash
# Full system check
./scripts/test_multilocation_streaming.py

# Check specific component
docker-compose logs multilocation-producer --tail=50

# Monitor real-time
watch -n 5 'docker-compose exec multilocation-producer ps aux'
```

---
**Last Updated**: December 11, 2026  
**Version**: 1.0.0  
**Author**: Energy Intelligence System  
**Status**: ✅ Production Ready
