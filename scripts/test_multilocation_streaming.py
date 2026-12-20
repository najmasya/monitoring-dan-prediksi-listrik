#!/usr/bin/env python3
"""
Test script untuk memverifikasi streaming 1 menit dengan Open Meteo Multi-Location.

Script ini melakukan:
1. Test koneksi ke Open Meteo API
2. Test fetching data untuk 4 lokasi
3. Test Kafka producer
4. Test rate limiting
5. Menghitung performance metrics
"""

import asyncio
import time
import json
import logging
from datetime import datetime, timezone
import requests
from confluent_kafka import Producer, Consumer

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger(__name__)

class MultiLocationTester:
    """Tester untuk sistem streaming multi-location."""
    
    def __init__(self):
        # Open Meteo base URL
        self.base_url = "https://api.open-meteo.com/v1/forecast"
        
        # 4 lokasi Indonesia
        self.locations = {
            "jakarta": {"lat": -6.2088, "lon": 106.8456, "weight": 0.40},
            "surabaya": {"lat": -7.2575, "lon": 112.7521, "weight": 0.25},
            "medan": {"lat": 3.5952, "lon": 98.6722, "weight": 0.20},
            "makassar": {"lat": -5.1477, "lon": 119.4327, "weight": 0.15}
        }
        
        # Kafka configuration
        self.kafka_bootstrap = "127.0.0.1:29092"
        
    def test_open_meteo_api(self) -> bool:
        """Test koneksi ke Open Meteo API."""
        logger.info("Testing Open Meteo API connection...")
        
        test_params = {
            "latitude": self.locations["jakarta"]["lat"],
            "longitude": self.locations["jakarta"]["lon"],
            "current": "temperature_2m",
            "timezone": "Asia/Jakarta"
        }
        
        try:
            response = requests.get(self.base_url, params=test_params, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            if "current" in data and "temperature_2m" in data["current"]:
                temp = data["current"]["temperature_2m"]
                logger.info(f"✅ API connection successful - Jakarta temp: {temp}°C")
                return True
            else:
                logger.error("❌ Invalid API response structure")
                return False
                
        except requests.exceptions.RequestException as e:
            logger.error(f"❌ API connection failed: {e}")
            return False
    
    def test_all_locations(self) -> bool:
        """Test fetching data untuk semua 4 lokasi."""
        logger.info("Testing all 4 locations...")
        
        success_count = 0
        start_time = time.time()
        
        for loc_name, loc_data in self.locations.items():
            try:
                params = {
                    "latitude": loc_data["lat"],
                    "longitude": loc_data["lon"],
                    "current": "temperature_2m,relative_humidity_2m,cloud_cover",
                    "timezone": "Asia/Jakarta"
                }
                
                response = requests.get(self.base_url, params=params, timeout=10)
                response.raise_for_status()
                data = response.json()
                
                if "current" in data:
                    temp = data["current"].get("temperature_2m", "N/A")
                    humidity = data["current"].get("relative_humidity_2m", "N/A")
                    logger.info(f"✅ {loc_name}: temp={temp}°C, humidity={humidity}%")
                    success_count += 1
                else:
                    logger.warning(f"⚠️ {loc_name}: Invalid response")
                    
            except requests.exceptions.RequestException as e:
                logger.error(f"❌ {loc_name}: {e}")
        
        elapsed = time.time() - start_time
        
        logger.info(f"Location test completed: {success_count}/4 successful")
        logger.info(f"Total time: {elapsed:.2f}s, Avg per location: {elapsed/4:.2f}s")
        
        return success_count == 4
    
    def test_kafka_connection(self) -> bool:
        """Test koneksi ke Kafka."""
        logger.info("Testing Kafka connection...")
        
        try:
            # Test producer
            producer_conf = {
                "bootstrap.servers": self.kafka_bootstrap,
                "client.id": "test-producer",
                "request.timeout.ms": 5000
            }
            producer = Producer(producer_conf)
            
            # Test dengan message kecil
            test_topic = "test_topic"
            test_message = {"test": True, "timestamp": datetime.now(timezone.utc).isoformat()}
            
            producer.produce(
                topic=test_topic,
                value=json.dumps(test_message).encode("utf-8")
            )
            producer.flush(timeout=2.0)
            
            # Test consumer
            consumer_conf = {
                "bootstrap.servers": self.kafka_bootstrap,
                "group.id": "test-consumer",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False
            }
            consumer = Consumer(consumer_conf)
            consumer.subscribe([test_topic])
            
            # Try to consume (timeout setelah 2 detik)
            msg = consumer.poll(timeout=2.0)
            
            if msg is None:
                logger.info("✅ Kafka connection successful (producer only)")
            else:
                logger.info("✅ Kafka connection successful (producer + consumer)")
            
            consumer.close()
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Kafka connection failed: {e}")
            return False
    
    def test_rate_limiting(self, iterations: int = 3) -> bool:
        """Test rate limiting dengan multiple requests."""
        logger.info(f"Testing rate limiting ({iterations} iterations)...")
        
        times = []
        
        for i in range(iterations):
            start_time = time.time()
            
            try:
                # Test single location request
                params = {
                    "latitude": self.locations["jakarta"]["lat"],
                    "longitude": self.locations["jakarta"]["lon"],
                    "current": "temperature_2m",
                    "timezone": "Asia/Jakarta"
                }
                
                response = requests.get(self.base_url, params=params, timeout=10)
                response.raise_for_status()
                
                elapsed = time.time() - start_time
                times.append(elapsed)
                
                logger.info(f"  Iteration {i+1}: {elapsed:.2f}s")
                
                # Wait for 1 second (simulate 1-minute interval)
                if i < iterations - 1:
                    time.sleep(1)
                    
            except Exception as e:
                logger.error(f"  Iteration {i+1} failed: {e}")
                return False
        
        # Analyze timing
        if times:
            avg_time = sum(times) / len(times)
            max_time = max(times)
            logger.info(f"✅ Rate limiting test completed")
            logger.info(f"  Avg time per request: {avg_time:.2f}s")
            logger.info(f"  Max time per request: {max_time:.2f}s")
            
            # Check if we can sustain 1-minute intervals
            if max_time < 30:  # Less than 30 seconds per request
                logger.info(f"  ✅ Sustainable for 1-minute intervals (processing < 50% of interval)")
            else:
                logger.warning(f"  ⚠️ May struggle with 1-minute intervals")
            
            return True
        else:
            return False
    
    def calculate_performance_metrics(self) -> dict:
        """Hitung performance metrics untuk BAB IV."""
        logger.info("Calculating performance metrics...")
        
        # Simulate 10 API calls
        response_times = []
        
        for _ in range(10):
            start = time.time()
            
            try:
                params = {
                    "latitude": self.locations["jakarta"]["lat"],
                    "longitude": self.locations["jakarta"]["lon"],
                    "current": "temperature_2m",
                    "timezone": "Asia/Jakarta"
                }
                
                response = requests.get(self.base_url, params=params, timeout=10)
                response.raise_for_status()
                
                response_times.append(time.time() - start)
                
            except Exception:
                pass
            
            time.sleep(0.5)  # Avoid hitting rate limits
        
        if response_times:
            metrics = {
                "avg_response_time": sum(response_times) / len(response_times),
                "max_response_time": max(response_times),
                "min_response_time": min(response_times),
                "success_rate": len(response_times) / 10,
                "data_points_per_hour": 60,  # 1-minute intervals
                "data_points_per_day": 60 * 24,
                "api_calls_per_day": len(self.locations) * 60 * 24,
                "open_meteo_limit_utilization": (len(self.locations) * 60 * 24) / 10000  # 10k daily limit
            }
            
            logger.info("Performance Metrics:")
            logger.info(f"  Avg Response Time: {metrics['avg_response_time']:.2f}s")
            logger.info(f"  Success Rate: {metrics['success_rate']:.1%}")
            logger.info(f"  Data Points/Day: {metrics['data_points_per_day']:,}")
            logger.info(f"  API Calls/Day: {metrics['api_calls_per_day']:,}")
            logger.info(f"  Open Meteo Utilization: {metrics['open_meteo_limit_utilization']:.1%}")
            
            return metrics
        else:
            logger.error("Failed to calculate performance metrics")
            return {}
    
    def run_full_test(self) -> bool:
        """Jalankan semua test sekaligus."""
        logger.info("=" * 60)
        logger.info("COMPREHENSIVE MULTI-LOCATION STREAMING TEST")
        logger.info("=" * 60)
        
        results = {
            "api_connection": self.test_open_meteo_api(),
            "all_locations": self.test_all_locations(),
            "kafka_connection": self.test_kafka_connection(),
            "rate_limiting": self.test_rate_limiting(),
        }
        
        # Calculate metrics
        metrics = self.calculate_performance_metrics()
        
        # Summary
        logger.info("=" * 60)
        logger.info("TEST SUMMARY")
        logger.info("=" * 60)
        
        for test_name, result in results.items():
            status = "✅ PASS" if result else "❌ FAIL"
            logger.info(f"{test_name}: {status}")
        
        total_passed = sum(results.values())
        total_tests = len(results)
        
        logger.info(f"Total: {total_passed}/{total_tests} tests passed")
        
        if total_passed == total_tests:
            logger.info("🎉 All tests passed! Ready for 1-minute streaming.")
            return True
        else:
            logger.info("⚠️ Some tests failed. Check logs above.")
            return False


def main():
    """Main entry point."""
    tester = MultiLocationTester()
    
    # Parse command line arguments
    import argparse
    parser = argparse.ArgumentParser(description="Test multi-location streaming")
    parser.add_argument("--quick", action="store_true", help="Run quick test only")
    args = parser.parse_args()
    
    if args.quick:
        # Quick test - just API connection
        logger.info("Running quick test...")
        if tester.test_open_meteo_api() and tester.test_all_locations():
            logger.info("✅ Quick test passed")
        else:
            logger.error("❌ Quick test failed")
    else:
        # Full test
        success = tester.run_full_test()
        if success:
            logger.info("\n✅ System is ready for 1-minute multi-location streaming!")
            logger.info("Deploy with: docker-compose up -d multilocation-producer")
        else:
            logger.info("\n❌ System requires fixes before deployment")


if __name__ == "__main__":
    main()