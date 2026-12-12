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

# Indonesia 13 Regional Representative Cities weighted by BPS 2024 distributed electricity (306,219.42 GWh, sum = 1.0000)
INDONESIA_LOCATIONS = {
    # Jawa & Bali (71.33%)
    "jakarta": {
        "name": "Jakarta",
        "region": "Jawa & Bali",
        "latitude": -6.2088,
        "longitude": 106.8456,
        "weight": 0.2174,
        "timezone": "Asia/Jakarta",
        "description": "DKI Jakarta & Banten (66,594.84 GWh)",
    },
    "bandung": {
        "name": "Bandung",
        "region": "Jawa & Bali",
        "latitude": -6.9175,
        "longitude": 107.6191,
        "weight": 0.2013,
        "timezone": "Asia/Jakarta",
        "description": "Jawa Barat (61,637.47 GWh)",
    },
    "surabaya": {
        "name": "Surabaya",
        "region": "Jawa & Bali",
        "latitude": -7.2575,
        "longitude": 112.7521,
        "weight": 0.1447,
        "timezone": "Asia/Jakarta",
        "description": "Jawa Timur (44,311.84 GWh)",
    },
    "semarang": {
        "name": "Semarang",
        "region": "Jawa & Bali",
        "latitude": -6.9667,
        "longitude": 110.4167,
        "weight": 0.1120,
        "timezone": "Asia/Jakarta",
        "description": "Jawa Tengah & DI Yogyakarta (34,282.61 GWh)",
    },
    "denpasar": {
        "name": "Denpasar",
        "region": "Jawa & Bali",
        "latitude": -8.6705,
        "longitude": 115.2126,
        "weight": 0.0379,
        "timezone": "Asia/Makassar",
        "description": "Bali, NTB, NTT (11,608.63 GWh)",
    },
    # Sumatra (17.05%)
    "medan": {
        "name": "Medan",
        "region": "Sumatra",
        "latitude": 3.5952,
        "longitude": 98.6722,
        "weight": 0.1122,
        "timezone": "Asia/Jakarta",
        "description": "Aceh, Sumut, Sumbar, Riau, Kepri (34,366.27 GWh)",
    },
    "palembang": {
        "name": "Palembang",
        "region": "Sumatra",
        "latitude": -2.9761,
        "longitude": 104.7754,
        "weight": 0.0583,
        "timezone": "Asia/Jakarta",
        "description": "Jambi, Sumsel, Bengkulu, Lampung, Babel (17,851.47 GWh)",
    },
    # Kalimantan (5.14%)
    "balikpapan": {
        "name": "Balikpapan",
        "region": "Kalimantan",
        "latitude": -1.2379,
        "longitude": 116.8529,
        "weight": 0.0333,
        "timezone": "Asia/Makassar",
        "description": "Kalsel, Kaltim, Kaltara (10,187.15 GWh)",
    },
    "pontianak": {
        "name": "Pontianak",
        "region": "Kalimantan",
        "latitude": -0.0263,
        "longitude": 109.3425,
        "weight": 0.0181,
        "timezone": "Asia/Jakarta",
        "description": "Kalbar & Kalteng (5,538.63 GWh)",
    },
    # Sulawesi (5.12%)
    "makassar": {
        "name": "Makassar",
        "region": "Sulawesi",
        "latitude": -5.1477,
        "longitude": 119.4327,
        "weight": 0.0357,
        "timezone": "Asia/Makassar",
        "description": "Sulsel, Sultra, Sulbar (10,917.52 GWh)",
    },
    "manado": {
        "name": "Manado",
        "region": "Sulawesi",
        "latitude": 1.4748,
        "longitude": 124.8421,
        "weight": 0.0155,
        "timezone": "Asia/Makassar",
        "description": "Sulut, Sulteng, Gorontalo (4,739.74 GWh)",
    },
    # Maluku & Papua (1.36%)
    "ambon": {
        "name": "Ambon",
        "region": "Maluku & Papua",
        "latitude": -3.6954,
        "longitude": 128.1814,
        "weight": 0.0066,
        "timezone": "Asia/Jayapura",
        "description": "Maluku & Maluku Utara (2,026.72 GWh)",
    },
    "jayapura": {
        "name": "Jayapura",
        "region": "Maluku & Papua",
        "latitude": -2.5916,
        "longitude": 140.6690,
        "weight": 0.0070,
        "timezone": "Asia/Jayapura",
        "description": "Papua & Papua Barat (2,156.53 GWh)",
    },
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
        """Fetch weather data for all Indonesian locations using Open-Meteo multi-coordinate batching."""
        loc_items = list(INDONESIA_LOCATIONS.items())
        latitudes = ",".join(str(loc["latitude"]) for _, loc in loc_items)
        longitudes = ",".join(str(loc["longitude"]) for _, loc in loc_items)
        now_iso = datetime.now(timezone.utc).isoformat()

        try:
            params = {
                "latitude": latitudes,
                "longitude": longitudes,
                "current": (
                    "temperature_2m,apparent_temperature,relative_humidity_2m,"
                    "shortwave_radiation,cloud_cover,wind_speed_10m,"
                    "precipitation,weather_code,is_day"
                ),
                "timezone": "UTC",
                "forecast_days": 1,
            }
            response = requests.get(self.BASE_URL, params=params, timeout=15)
            response.raise_for_status()
            payload = response.json()
            entries = payload if isinstance(payload, list) else [payload]

            if len(entries) == len(loc_items):
                results: Dict[str, Optional[WeatherMetrics]] = {}
                for (loc_id, _), entry in zip(loc_items, entries):
                    current = entry.get("current", {}) if isinstance(entry, dict) else {}
                    results[loc_id] = WeatherMetrics(
                        location=loc_id,
                        timestamp=now_iso,
                        temperature_2m=float(current.get("temperature_2m", 0.0) or 0.0),
                        apparent_temperature=float(current.get("apparent_temperature", 0.0) or 0.0),
                        relative_humidity_2m=float(current.get("relative_humidity_2m", 0.0) or 0.0),
                        shortwave_radiation=float(current.get("shortwave_radiation", 0.0) or 0.0),
                        cloud_cover=float(current.get("cloud_cover", 0.0) or 0.0),
                        wind_speed_10m=float(current.get("wind_speed_10m", 0.0) or 0.0),
                        precipitation=float(current.get("precipitation", 0.0) or 0.0),
                        weather_code=int(current.get("weather_code", 0) or 0),
                        is_day=bool(current.get("is_day", 1)),
                    )
                return results
        except Exception as exc:
            logger.warning("Batch multi-coordinate fetch failed (%s), falling back to per-city requests", exc)

        results = {}
        with ThreadPoolExecutor(max_workers=6) as executor:
            future_to_location = {
                executor.submit(self._fetch_single_location, loc_id, loc_data): loc_id
                for loc_id, loc_data in loc_items
            }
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
        """Calculate normalized national weather impact factor based on weighted contributions."""
        if not weather_data:
            return 1.0

        national_factor = 0.0
        total_weight = 0.0

        for loc_id, metrics in weather_data.items():
            if metrics is None or loc_id not in INDONESIA_LOCATIONS:
                continue
            weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            national_factor += metrics.weather_factor * weight
            total_weight += weight

        if total_weight == 0.0:
            return 1.0

        return round(national_factor / total_weight, 3)

    def get_renewable_potential(self, weather_data: Dict[str, Optional[WeatherMetrics]]) -> Dict[str, float]:
        """Calculate normalized renewable energy potential across Indonesian locations."""
        solar_total = 0.0
        wind_total = 0.0
        total_weight = 0.0

        for loc_id, metrics in weather_data.items():
            if metrics is None or loc_id not in INDONESIA_LOCATIONS:
                continue
            weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            solar_total += metrics.solar_potential * weight
            wind_total += metrics.wind_potential * weight
            total_weight += weight

        if total_weight > 0.0:
            solar_total /= total_weight
            wind_total /= total_weight

        return {
            "solar_potential": round(solar_total, 3),
            "wind_potential": round(wind_total, 3),
            "total_renewable_potential": round(solar_total + wind_total, 3),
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
        event_id = f"weather:{metrics.location}:{int(time.time() * 1000)}"
        location_data = INDONESIA_LOCATIONS[metrics.location]
        
        return {
            "event_id": event_id,
            "event_time": metrics.timestamp,
            "payload_version": "2.0.0",
            "source": "open_meteo_multilocation",
            "partition_key": metrics.location,
            "stream_type": "weather_telemetry",
            "data": {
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
        """Build national summary event aggregating all Indonesian cities into zone ID."""
        event_id = f"national:summary:{int(time.time() * 1000)}"
        successful_locations = [loc for loc, data in weather_data.items() if data is not None]

        totals = {
            "temperature_2m": 0.0,
            "apparent_temperature": 0.0,
            "relative_humidity_2m": 0.0,
            "shortwave_radiation": 0.0,
            "cloud_cover": 0.0,
            "wind_speed_10m": 0.0,
            "precipitation": 0.0,
        }
        total_weight = 0.0

        for loc_id, metrics in weather_data.items():
            if metrics is None or loc_id not in INDONESIA_LOCATIONS:
                continue
            weight = INDONESIA_LOCATIONS[loc_id]["weight"]
            totals["temperature_2m"] += metrics.temperature_2m * weight
            totals["apparent_temperature"] += metrics.apparent_temperature * weight
            totals["relative_humidity_2m"] += metrics.relative_humidity_2m * weight
            totals["shortwave_radiation"] += metrics.shortwave_radiation * weight
            totals["cloud_cover"] += metrics.cloud_cover * weight
            totals["wind_speed_10m"] += metrics.wind_speed_10m * weight
            totals["precipitation"] += metrics.precipitation * weight
            total_weight += weight

        if total_weight > 0:
            avgs = {k: round(v / total_weight, 2) for k, v in totals.items()}
        else:
            avgs = {k: 0.0 for k in totals}

        now_iso = datetime.now(timezone.utc).isoformat()
        return {
            "event_id": event_id,
            "event_time": now_iso,
            "payload_version": "2.0.0",
            "source": "open_meteo_multilocation",
            "partition_key": "ID",
            "stream_type": "national_summary",
            "data": {
                "country": "Indonesia",
                "zone": "ID",
                "timestamp": now_iso,
                "national_weather_factor": national_factor,
                "demand_adjustment": f"+{int((national_factor - 1) * 100)}%",
                "avg_temperature": round(avgs["temperature_2m"], 1),
                "avg_apparent_temperature": round(avgs["apparent_temperature"], 1),
                "avg_humidity": round(avgs["relative_humidity_2m"], 1),
                "avg_shortwave_radiation": avgs["shortwave_radiation"],
                "avg_cloud_cover": avgs["cloud_cover"],
                "avg_wind_speed": avgs["wind_speed_10m"],
                "avg_precipitation": avgs["precipitation"],
                "successful_locations": successful_locations,
                "total_locations": len(INDONESIA_LOCATIONS),
                "success_rate": len(successful_locations) / len(INDONESIA_LOCATIONS),
                "renewable_potential": renewable_potential,
                "location_weights": {loc: data["weight"] for loc, data in INDONESIA_LOCATIONS.items()},
            },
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
            topic = f"{self.settings.topic_weather}{location_id}"
            
            try:
                payload_bytes = json.dumps(event).encode("utf-8")
                self.producer.produce(
                    topic=topic,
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
        event = self.build_national_summary_event(
            weather_data, national_factor, renewable_potential
        )
        
        try:
            payload_bytes = json.dumps(event).encode("utf-8")
            self.producer.produce(
                topic="national_summary",
                key="ID".encode("utf-8"),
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
            f"published={published}/{len(INDONESIA_LOCATIONS)} locations, "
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