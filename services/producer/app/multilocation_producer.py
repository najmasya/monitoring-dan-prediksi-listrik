"""
Open Meteo Multi-Location Producer for Indonesia.
Streams weather data from 4 major Indonesian cities for electricity demand forecasting.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from confluent_kafka import Producer

from .config import Settings, get_settings

logger = logging.getLogger("multilocation_producer")

# Indonesia Major Cities for National Grid Representation
INDONESIA_LOCATIONS = {
    "jakarta": {
        "name": "Jakarta",
        "latitude": -6.2088,
        "longitude": 106.8456,
        "weight": 0.40,  # 40% national contribution
        "timezone": "Asia/Jakarta",
        "description": "National capital, largest electricity demand"
    },
    "surabaya": {
        "name": "Surabaya",
        "latitude": -7.2575,
        "longitude": 112.7521,
        "weight": 0.25,  # 25% national contribution
        "timezone": "Asia/Jakarta",
        "description": "East Java industrial hub"
    },
    "medan": {
        "name": "Medan",
        "latitude": 3.5952,
        "longitude": 98.6722,
        "weight": 0.20,  # 20% national contribution
        "timezone": "Asia/Jakarta",
        "description": "Sumatra regional center"
    },
    "makassar": {
        "name": "Makassar",
        "latitude": -5.1477,
        "longitude": 119.4327,
        "weight": 0.15,  # 15% national contribution
        "timezone": "Asia/Jakarta",
        "description": "Eastern Indonesia gateway"
    }
}

@dataclass
class WeatherMetrics:
    """Weather metrics relevant for electricity demand forecasting."""
    location: str
    timestamp: str
    temperature_2m: float
    apparent_temperature: float
    relative_humidity_2m: float
    shortwave_radiation: float  # W/m² - solar potential
    cloud_cover: float  # percentage
    wind_speed_10m: float  # km/h - wind potential
    precipitation: float  # mm
    weather_code: int
    is_day: bool
    
    @property
    def weather_factor(self) -> float:
        """
        Calculate weather impact factor for electricity demand.
        Returns multiplier for base electricity demand.
        """
        factor = 1.0  # Base factor
        
        # Temperature impact (optimal 22-28°C for Indonesia)
        temp = self.temperature_2m
        if temp < 22:
            # Cold weather: heating needs increase (less relevant for Indonesia)
            factor += (22 - temp) * 0.01  # +1% per °C below 22
        elif temp > 28:
            # Hot weather: cooling needs increase significantly
            factor += (temp - 28) * 0.03  # +3% per °C above 28
            
        # Humidity impact (high humidity increases perceived temperature)
        humidity = self.relative_humidity_2m
        if humidity > 80:
            factor += (humidity - 80) * 0.001  # +0.1% per % above 80
            
        # Cloud cover impact (affects solar, increases lighting)
        cloud = self.cloud_cover
        factor += (cloud / 100) * 0.1  # +10% at 100% cloud cover
        
        # Precipitation impact (rain increases indoor activity)
        if self.precipitation > 0:
            factor += min(self.precipitation * 0.02, 0.1)  # max +10% for heavy rain
            
        return round(factor, 3)
    
    @property
    def solar_potential(self) -> float:
        """Calculate solar generation potential (0-1 scale)."""
        if not self.is_day:
            return 0.0
            
        # Solar potential based on radiation and cloud cover
        base_potential = min(self.shortwave_radiation / 1000, 1.0)  # Max 1000 W/m²
        cloud_effect = 1.0 - (self.cloud_cover / 100) * 0.7  # Clouds reduce by up to 70%
        
        return round(base_potential * cloud_effect, 3)
    
    @property
    def wind_potential(self) -> float:
        """Calculate wind generation potential (0-1 scale)."""
        # Wind turbines typically start at 3.5 m/s (~12.6 km/h)
        if self.wind_speed_10m < 12.6:
            return 0.0
        elif self.wind_speed_10m < 25:  # 25 km/h = 6.94 m/s
            return min((self.wind_speed_10m - 12.6) / 12.4, 1.0)  # Linear scaling
        else:
            return 1.0  # Max output


class OpenMeteoMultiLocationClient:
    """Client for fetching weather data from multiple locations in single API call."""
    
    BASE_URL = "https://api.open-meteo.com/v1/forecast"
    
    def __init__(self):
        self.settings = get_settings()
        
    def fetch_all_locations(self) -> Dict[str, Optional[WeatherMetrics]]:
        """
        Fetch weather data for all 4 locations in parallel.
        Uses Open Meteo's multi-location request capability.
        """
        results = {}
        
        with ThreadPoolExecutor(max_workers=4) as executor:
            # Submit all location fetches
            future_to_location = {
                executor.submit(self._fetch_single_location, loc_id, loc_data): loc_id
                for loc_id, loc_data in INDONESIA_LOCATIONS.items()
            }
            
            # Collect results
            for future in as_completed(future_to_location):
                loc_id = future_to_location[future]
                try:
                    results[loc_id] = future.result(timeout=10)
                    logger.debug(f"Successfully fetched weather for {loc_id}")
                except Exception as e:
                    logger.error(f"Failed to fetch weather for {loc_id}: {e}")
                    results[loc_id] = None
                    
        return results
    
    def _fetch_single_location(self, location_id: str, location_data: Dict) -> Optional[WeatherMetrics]:
        """Fetch weather data for a single location."""
        try:
            params = {
                "latitude": location_data["latitude"],
                "longitude": location_data["longitude"],
                "current": "temperature_2m,apparent_temperature,relative_humidity_2m,"
                          "shortwave_radiation,cloud_cover,wind_speed_10m,"
                          "precipitation,weather_code,is_day",
                "timezone": location_data["timezone"],
                "forecast_days": 1
            }
            
            response = requests.get(self.BASE_URL, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            current = data.get("current", {})
            
            return WeatherMetrics(
                location=location_id,
                timestamp=datetime.now(timezone.utc).isoformat(),
                temperature_2m=current.get("temperature_2m", 0.0),
                apparent_temperature=current.get("apparent_temperature", 0.0),
                relative_humidity_2m=current.get("relative_humidity_2m", 0.0),
                shortwave_radiation=current.get("shortwave_radiation", 0.0),
                cloud_cover=current.get("cloud_cover", 0.0),
                wind_speed_10m=current.get("wind_speed_10m", 0.0),
                precipitation=current.get("precipitation", 0.0),
                weather_code=current.get("weather_code", 0),
                is_day=bool(current.get("is_day", 1))
            )
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed for {location_id}: {e}")
            return None
        except (KeyError, ValueError) as e:
            logger.error(f"Data parsing failed for {location_id}: {e}")
            return None
    
    def calculate_national_weather_factor(self, weather_data: Dict[str, Optional[WeatherMetrics]]) -> float:
        """
        Calculate national weather impact factor based on weighted contributions.
        
        Formula: Σ(location_weather_factor × location_weight)
        """
        if not weather_data:
            return 1.0  # Default neutral factor
            
        national_factor = 0.0
        valid_locations = 0
        
        for loc_id, metrics in weather_data.items():
            if metrics is None:
                continue
                
            location_weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            location_factor = metrics.weather_factor
            
            national_factor += location_factor * location_weight
            valid_locations += 1
            
        # If no valid data, return neutral
        if valid_locations == 0:
            return 1.0
            
        return round(national_factor, 3)
    
    def get_renewable_potential(self, weather_data: Dict[str, Optional[WeatherMetrics]]) -> Dict[str, float]:
        """Calculate renewable energy potential across locations."""
        solar_total = 0.0
        wind_total = 0.0
        
        for loc_id, metrics in weather_data.items():
            if metrics is None:
                continue
                
            location_weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            solar_total += metrics.solar_potential * location_weight
            wind_total += metrics.wind_potential * location_weight
            
        return {
            "solar_potential": round(solar_total, 3),
            "wind_potential": round(wind_total, 3),
            "total_renewable_potential": round(solar_total + wind_total, 3)
        }


class MultiLocationProducer:
    """Kafka producer for multi-location weather data."""
    
    def __init__(self, settings: Optional[Settings] = None):
        self.settings = settings or get_settings()
        self.client = OpenMeteoMultiLocationClient()
        
        # Kafka producer configuration
        producer_conf = {
            "bootstrap.servers": self.settings.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "retry.backoff.ms": 300,
            "client.id": "multilocation-weather-producer",
        }
        self.producer = Producer(producer_conf)
        
    def _delivery_report(self, err, msg):
        """Kafka delivery report callback."""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")
    
    def build_weather_event(self, metrics: WeatherMetrics) -> Dict[str, Any]:
        """Build standardized weather event for Kafka."""
        event_id = f"weather:{metrics.location}:{metrics.timestamp.replace(':', '-')}"
        location_data = INDONESIA_LOCATIONS[metrics.location]
        ingest_time = datetime.now(timezone.utc).isoformat()
        
        return {
            "event_id": event_id,
            "event_time": metrics.timestamp,
            "ingest_time": ingest_time,
            "payload_version": "2.0.0",
            "source": "open_meteo_multilocation",
            "partition_key": metrics.location,
            "stream_type": "live_telemetry",
            "data": {
                "city": metrics.location,
                "datetime": metrics.timestamp,
                "location": metrics.location,
                "location_name": location_data["name"],
                "latitude": location_data["latitude"],
                "longitude": location_data["longitude"],
                "national_weight": location_data["weight"],
                "timestamp": metrics.timestamp,
                "temperature_2m": metrics.temperature_2m,
                "apparent_temperature": metrics.apparent_temperature,
                "relative_humidity_2m": metrics.relative_humidity_2m,
                "shortwave_radiation": metrics.shortwave_radiation,
                "cloud_cover": metrics.cloud_cover,
                "wind_speed_10m": metrics.wind_speed_10m,
                "precipitation": metrics.precipitation,
                "weather_code": metrics.weather_code,
                "is_day": metrics.is_day,
                "weather_factor": metrics.weather_factor,
                "solar_potential": metrics.solar_potential,
                "wind_potential": metrics.wind_potential,
                "demand_impact": f"+{int((metrics.weather_factor - 1) * 100)}%"
            }
        }
    
    def build_national_summary_event(self, 
                                    weather_data: Dict[str, Optional[WeatherMetrics]],
                                    national_factor: float,
                                    renewable_potential: Dict[str, float]) -> Dict[str, Any]:
        """Build national summary event for enhanced demand forecasting."""
        event_id = f"national:summary:{int(time.time() * 1000)}"
        
        # Count successful locations
        successful_locations = [loc for loc, data in weather_data.items() if data is not None]
        
        # Calculate average metrics
        avg_temperature = 0.0
        avg_humidity = 0.0
        total_weight = 0.0
        
        for loc_id, metrics in weather_data.items():
            if metrics is None:
                continue
                
            weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            avg_temperature += metrics.temperature_2m * weight
            avg_humidity += metrics.relative_humidity_2m * weight
            total_weight += weight
        
        if total_weight > 0:
            avg_temperature = round(avg_temperature / total_weight, 1)
            avg_humidity = round(avg_humidity / total_weight, 1)
        
        now = datetime.now(timezone.utc).isoformat()
        return {
            "event_id": event_id,
            "event_time": now,
            "ingest_time": now,
            "payload_version": "2.0.0",
            "source": "open_meteo_multilocation",
            "partition_key": "national",
            "stream_type": "live_telemetry",
            "data": {
                "city": "national",
                "datetime": now,
                "temperature_2m": avg_temperature,
                "relative_humidity_2m": avg_humidity,
                "precipitation": None,
                "weather_kind": "national_summary",
                "country": "Indonesia",
                "zone": "ID",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "national_weather_factor": national_factor,
                "demand_adjustment": f"+{int((national_factor - 1) * 100)}%",
                "avg_temperature": avg_temperature,
                "avg_humidity": avg_humidity,
                "successful_locations": successful_locations,
                "total_locations": len(INDONESIA_LOCATIONS),
                "success_rate": len(successful_locations) / len(INDONESIA_LOCATIONS),
                "renewable_potential": renewable_potential,
                "location_weights": {loc: data["weight"] for loc, data in INDONESIA_LOCATIONS.items()}
            }
        }
    
    def publish_weather_events(self, weather_data: Dict[str, Optional[WeatherMetrics]]):
        """Publish weather events for all locations."""
        published_count = 0
        
        for location_id, metrics in weather_data.items():
            if metrics is None:
                logger.warning(f"Skipping {location_id} - no weather data")
                continue
                
            # Build and publish event
            event = self.build_weather_event(metrics)
            try:
                payload_bytes = json.dumps(event).encode("utf-8")
                self.producer.produce(
                    topic=self.settings.topic_weather,
                    key=location_id.encode("utf-8"),
                    value=payload_bytes,
                    callback=self._delivery_report
                )
                self.producer.poll(0)
                
                published_count += 1
                logger.info(
                    f"Published {location_id}: "
                    f"temp={metrics.temperature_2m}°C, "
                    f"factor={metrics.weather_factor}, "
                    f"solar={metrics.solar_potential}, "
                    f"wind={metrics.wind_potential}"
                )
                
            except Exception as e:
                logger.error(f"Failed to publish {location_id}: {e}")
        
        return published_count
    
    def publish_national_summary(self, 
                                weather_data: Dict[str, Optional[WeatherMetrics]],
                                national_factor: float,
                                renewable_potential: Dict[str, float]):
        """Publish national summary event."""
        event = self.build_national_summary_event(weather_data, national_factor, renewable_potential)
        
        try:
            payload_bytes = json.dumps(event).encode("utf-8")
            self.producer.produce(
                topic=self.settings.topic_weather,
                key="national".encode("utf-8"),
                value=payload_bytes,
                callback=self._delivery_report
            )
            self.producer.poll(0)
            
            logger.info(
                f"National summary: factor={national_factor}, "
                f"renewable={renewable_potential['total_renewable_potential']}"
            )
            
        except Exception as e:
            logger.error(f"Failed to publish national summary: {e}")
    
    def run_streaming_cycle(self):
        """Run one complete streaming cycle."""
        logger.info("Starting multi-location weather streaming cycle...")
        
        # 1. Fetch weather data for all locations
        weather_data = self.client.fetch_all_locations()
        
        # 2. Calculate national metrics
        national_factor = self.client.calculate_national_weather_factor(weather_data)
        renewable_potential = self.client.get_renewable_potential(weather_data)
        
        # 3. Publish location-specific events
        published = self.publish_weather_events(weather_data)
        
        # 4. Publish national summary
        self.publish_national_summary(weather_data, national_factor, renewable_potential)
        
        # 5. Flush producer
        self.producer.flush(timeout=5.0)
        
        logger.info(
            f"Streaming cycle completed: "
            f"published={published}/4 locations, "
            f"national_factor={national_factor}, "
            f"renewable_potential={renewable_potential['total_renewable_potential']}"
        )
        
        return {
            "published_locations": published,
            "national_factor": national_factor,
            "renewable_potential": renewable_potential,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
    
    def run_continuous_streaming(self, interval_seconds: float = 300.0, max_cycles: Optional[int] = None):
        """
        Run continuous streaming with specified interval.
        
        Args:
            interval_seconds: Time between streaming cycles (default 5 minutes)
            max_cycles: Maximum number of cycles to run (None for infinite)
        """
        logger.info(
            f"Starting continuous multi-location streaming "
            f"(interval: {interval_seconds}s, max_cycles: {max_cycles})"
        )
        
        cycle_count = 0
        
        try:
            while True:
                cycle_count += 1
                logger.info(f"Starting streaming cycle #{cycle_count}")
                
                # Run streaming cycle
                result = self.run_streaming_cycle()
                
                # Check max cycles
                if max_cycles and cycle_count >= max_cycles:
                    logger.info(f"Reached max cycles: {max_cycles}")
                    break
                
                # Wait for next cycle
                logger.info(f"Waiting {interval_seconds}s for next cycle...")
                time.sleep(interval_seconds)
                
        except KeyboardInterrupt:
            logger.info("Streaming interrupted by user")
        except Exception as e:
            logger.error(f"Streaming error: {e}")
        finally:
            # Final flush
            self.producer.flush(timeout=10.0)
            logger.info(f"Streaming completed. Total cycles: {cycle_count}")


def main():
    """Main entry point for multi-location producer."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description="Open Meteo Multi-Location Weather Producer for Indonesia"
    )
    parser.add_argument("--interval", type=float, default=300.0,
                       help="Interval between streaming cycles in seconds (default: 300 = 5 minutes)")
    parser.add_argument("--max-cycles", type=int, default=None,
                       help="Maximum number of streaming cycles to run")
    parser.add_argument("--single-cycle", action="store_true",
                       help="Run only one streaming cycle and exit")
    parser.add_argument("--test", action="store_true",
                       help="Test mode - run one cycle with verbose logging")
    
    args = parser.parse_args()
    
    # Configure logging
    log_level = logging.DEBUG if args.test else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="[%(asctime)s] %(levelname)s [%(name)s]: %(message)s",
    )
    
    # Log startup information
    logger.info("=" * 60)
    logger.info("Open Meteo Multi-Location Producer")
    logger.info(f"Locations: {', '.join(INDONESIA_LOCATIONS.keys())}")
    logger.info(f"Weights: {', '.join(f'{k}:{v['weight']}' for k, v in INDONESIA_LOCATIONS.items())}")
    logger.info("=" * 60)
    
    # Create and run producer
    producer = MultiLocationProducer()
    
    if args.single_cycle or args.test:
        # Run single cycle
        logger.info("Running single streaming cycle...")
        result = producer.run_streaming_cycle()
        logger.info(f"Single cycle completed: {result}")
    else:
        # Run continuous streaming
        producer.run_continuous_streaming(
            interval_seconds=args.interval,
            max_cycles=args.max_cycles
        )


if __name__ == "__main__":
    main()
