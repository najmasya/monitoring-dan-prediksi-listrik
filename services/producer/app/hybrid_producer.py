"""
Hybrid Producer combining Electricity Maps historical data with Open Meteo weather data.
Provides realistic streaming simulation for electricity demand forecasting.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from dataclasses import dataclass

from confluent_kafka import Producer

from .config import Settings, get_settings
from .openmeteo import OpenMeteoClient, WeatherEventBuilder, get_weather_context
from .replay import read_replay_records
from .contract import (
    build_demand_event,
    build_fuel_generation_event,
    build_generation_event,
)

logger = logging.getLogger("hybrid_producer")

@dataclass
class HybridRecord:
    """Combined record with electricity and weather data."""
    timestamp: str
    zone: str
    electricity_data: Dict[str, Any]
    weather_data: Dict[str, Any]
    
    @property
    def enhanced_electricity_data(self) -> Dict[str, Any]:
        """Enhance electricity data with weather context."""
        enhanced = self.electricity_data.copy()
        enhanced.update({
            "weather_context": self.weather_data,
            "weather_factor": self.weather_data.get("weather_factor", 1.0),
            "timestamp": self.timestamp,
            "source": "hybrid_streaming"
        })
        
        # Adjust load based on weather if available
        if "total_load_mw" in enhanced:
            base_load = enhanced["total_load_mw"]
            weather_factor = self.weather_data.get("weather_factor", 1.0)
            enhanced["adjusted_load_mw"] = base_load * weather_factor
            
        return enhanced


class HybridStreamProducer:
    """Hybrid producer combining historical electricity data with real-time weather."""
    
    def __init__(self, settings: Optional[Settings] = None):
        self.settings = settings or get_settings()
        self.openmeteo_client = OpenMeteoClient(
            latitude=self.settings.openmeteo_latitude,
            longitude=self.settings.openmeteo_longitude
        )
        self.weather_event_builder = WeatherEventBuilder()
        
        # Kafka producer configuration
        producer_conf = {
            "bootstrap.servers": self.settings.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "retry.backoff.ms": 300,
            "client.id": "hybrid-producer-node-a",
        }
        self.producer = Producer(producer_conf)
        
        # State management
        self.current_weather = None
        self.weather_thread = None
        self.is_running = False
        
    def start_weather_polling(self, interval_seconds: float = 60.0):
        """Start background thread to poll weather data."""
        self.is_running = True
        
        def poll_weather():
            while self.is_running:
                try:
                    weather_data = self.openmeteo_client.get_current_weather()
                    self.current_weather = weather_data
                    logger.debug(f"Weather data updated: {weather_data.temperature_2m}°C")
                    
                    # Publish weather event
                    weather_event = self.weather_event_builder.build_weather_event(
                        weather_data, zone=self.settings.maps_zone
                    )
                    self._publish_to_kafka(self.settings.topic_weather, weather_event)
                    
                except Exception as e:
                    logger.error(f"Weather polling error: {e}")
                
                time.sleep(interval_seconds)
        
        self.weather_thread = threading.Thread(target=poll_weather, daemon=True)
        self.weather_thread.start()
        logger.info(f"Weather polling started with {interval_seconds}s interval")
    
    def stop_weather_polling(self):
        """Stop background weather polling."""
        self.is_running = False
        if self.weather_thread:
            self.weather_thread.join(timeout=5.0)
        logger.info("Weather polling stopped")
    
    def create_hybrid_record(self, electricity_record: Dict[str, Any]) -> HybridRecord:
        """Combine electricity data with current weather."""
        timestamp = electricity_record.get("datetime", 
                                         datetime.now(timezone.utc).isoformat())
        
        # Get current weather or use default
        if self.current_weather:
            weather_dict = {
                "timestamp": self.current_weather.timestamp,
                "temperature": self.current_weather.temperature_2m,
                "humidity": self.current_weather.relative_humidity_2m,
                "precipitation": self.current_weather.precipitation,
                "cloud_cover": self.current_weather.cloud_cover,
                "wind_speed": self.current_weather.wind_speed_10m,
                "weather_factor": self.current_weather.weather_factor,
                "is_day": self.current_weather.is_day
            }
        else:
            # Fallback to direct API call
            weather_context = get_weather_context()
            weather_dict = weather_context
        
        return HybridRecord(
            timestamp=timestamp,
            zone=electricity_record.get("zone", self.settings.maps_zone),
            electricity_data=electricity_record,
            weather_data=weather_dict
        )
    
    def _publish_to_kafka(self, topic: str, event: Dict[str, Any]):
        """Publish event to Kafka topic."""
        try:
            payload_bytes = json.dumps(event).encode("utf-8")
            partition_key = str(event.get("partition_key", "default")).encode("utf-8")
            
            self.producer.produce(
                topic=topic,
                key=partition_key,
                value=payload_bytes,
                callback=self._delivery_report
            )
            self.producer.poll(0)
            
            logger.debug(f"Published to {topic}: {event.get('event_id')}")
            
        except Exception as e:
            logger.error(f"Failed to publish to {topic}: {e}")
    
    def _delivery_report(self, err, msg):
        """Delivery report callback for Kafka."""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
    
    def publish_hybrid_record(self, hybrid_record: HybridRecord):
        """Publish all events from a hybrid record."""
        
        # 1. Publish enhanced electricity events
        enhanced_data = hybrid_record.enhanced_electricity_data
        
        try:
            demand_event = build_demand_event(
                zone=hybrid_record.zone,
                event_time=hybrid_record.timestamp,
                total_load_mw=enhanced_data.get("total_load_mw"),
                source="hybrid_streaming",
                stream_type="enhanced_telemetry",
                metadata={"weather_factor": hybrid_record.weather_data.get("weather_factor", 1.0)}
            )
            self._publish_to_kafka(self.settings.topic_demand, demand_event)
        except Exception as e:
            logger.warning(f"Failed to build demand event: {e}")
        
        try:
            # Publish generation events if available
            fuel_mix = enhanced_data.get("fuel_mix", {})
            if fuel_mix:
                gen_event = build_generation_event(
                    zone=hybrid_record.zone,
                    event_time=hybrid_record.timestamp,
                    fuel_values=fuel_mix,
                    source="hybrid_streaming",
                    stream_type="enhanced_telemetry"
                )
                self._publish_to_kafka(self.settings.topic_generation, gen_event)
                
                fuel_event = build_fuel_generation_event(
                    zone=hybrid_record.zone,
                    event_time=hybrid_record.timestamp,
                    production_values=fuel_mix,
                    source="hybrid_streaming",
                    stream_type="enhanced_telemetry"
                )
                self._publish_to_kafka(self.settings.topic_fuel_generation, fuel_event)
                
        except Exception as e:
            logger.warning(f"Failed to build generation events: {e}")
        
        # 2. Publish weather event
        try:
            if self.current_weather:
                weather_event = self.weather_event_builder.build_weather_event(
                    self.current_weather, zone=hybrid_record.zone
                )
                self._publish_to_kafka(self.settings.topic_weather, weather_event)
        except Exception as e:
            logger.warning(f"Failed to publish weather event: {e}")
    
    def run_hybrid_stream(self, 
                         max_records: Optional[int] = None,
                         interval_seconds: float = 5.0,
                         speed_factor: float = 60.0):
        """
        Run hybrid streaming with historical replay and real-time weather.
        
        Args:
            max_records: Maximum number of records to process
            interval_seconds: Interval between records (simulated)
            speed_factor: Speed multiplier for historical replay (60 = 60x real-time)
        """
        logger.info("Starting hybrid streaming with weather integration")
        
        # Start weather polling
        self.start_weather_polling(interval_seconds=self.settings.weather_poll_interval)
        
        try:
            # Load historical data
            records_gen = read_replay_records(self.settings.maps_replay_file)
            
            sent_count = 0
            prev_timestamp = None
            
            for electricity_record in records_gen:
                if not self.is_running:
                    break
                
                # Create hybrid record
                hybrid_record = self.create_hybrid_record(electricity_record)
                
                # Simulate real-time intervals
                if prev_timestamp and speed_factor > 0:
                    current_time = datetime.fromisoformat(hybrid_record.timestamp.replace('Z', '+00:00'))
                    prev_time = datetime.fromisoformat(prev_timestamp.replace('Z', '+00:00'))
                    
                    real_delay = (current_time - prev_time).total_seconds()
                    simulated_delay = real_delay / speed_factor
                    
                    if simulated_delay > 0:
                        time.sleep(simulated_delay)
                
                # Publish hybrid record
                self.publish_hybrid_record(hybrid_record)
                sent_count += 1
                
                # Log progress
                if sent_count % 10 == 0 or sent_count == 1:
                    weather_info = hybrid_record.weather_data
                    logger.info(
                        f"[{sent_count}] Hybrid record published: "
                        f"time={hybrid_record.timestamp}, "
                        f"temp={weather_info.get('temperature', 'N/A')}°C, "
                        f"factor={weather_info.get('weather_factor', 1.0):.2f}"
                    )
                
                prev_timestamp = hybrid_record.timestamp
                
                # Check max records
                if max_records and sent_count >= max_records:
                    logger.info(f"Reached max records limit: {max_records}")
                    break
                
                # Apply additional interval if needed
                if interval_seconds > 0 and speed_factor <= 0:
                    time.sleep(interval_seconds)
        
        except KeyboardInterrupt:
            logger.info("Hybrid streaming interrupted by user")
        except Exception as e:
            logger.error(f"Hybrid streaming error: {e}")
        finally:
            # Cleanup
            self.stop_weather_polling()
            self.producer.flush(timeout=10.0)
            logger.info(f"Hybrid streaming completed. Total records: {sent_count}")
    
    async def run_hybrid_stream_async(self, 
                                     max_records: Optional[int] = None,
                                     interval_seconds: float = 5.0,
                                     speed_factor: float = 60.0):
        """Async version of hybrid streaming."""
        # Implementation similar to run_hybrid_stream but with async/await
        pass


def main():
    """Main entry point for hybrid producer."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description="Hybrid Producer - Electricity Maps + Open Meteo"
    )
    parser.add_argument("--mode", choices=["hybrid", "weather-only", "electricity-only"],
                       default="hybrid", help="Streaming mode")
    parser.add_argument("--limit", type=int, default=None,
                       help="Maximum number of records")
    parser.add_argument("--interval", type=float, default=5.0,
                       help="Interval between records (seconds)")
    parser.add_argument("--speed", type=float, default=60.0,
                       help="Speed factor for historical replay (60 = 60x real-time)")
    parser.add_argument("--weather-interval", type=float, default=60.0,
                       help="Weather polling interval (seconds)")
    
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(levelname)s [%(name)s]: %(message)s",
    )
    
    # Update settings
    settings = get_settings()
    settings.weather_poll_interval = args.weather_interval
    
    # Create and run hybrid producer
    producer = HybridStreamProducer(settings=settings)
    
    try:
        producer.run_hybrid_stream(
            max_records=args.limit,
            interval_seconds=args.interval,
            speed_factor=args.speed
        )
    except KeyboardInterrupt:
        logger.info("Program terminated by user")
    finally:
        producer.stop_weather_polling()


if __name__ == "__main__":
    main()