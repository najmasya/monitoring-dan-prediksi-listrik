"""
Open Meteo API Integration for real-time weather data streaming.
Provides weather context for electricity demand forecasting.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict
import requests
from dataclasses import dataclass

logger = logging.getLogger("openmeteo")

@dataclass
class WeatherData:
    """Structured weather data from Open Meteo API."""
    timestamp: str
    temperature_2m: float
    relative_humidity_2m: float
    precipitation: float
    cloud_cover: float
    wind_speed_10m: float
    weather_code: int
    is_day: bool
    
    @property
    def weather_factor(self) -> float:
        """Calculate weather impact factor for electricity demand."""
        # Base factor: 1.0 (neutral weather)
        factor = 1.0
        
        # Temperature impact (optimal at 20-25°C)
        if self.temperature_2m < 15:
            factor += 0.15  # Cold weather increases heating demand
        elif self.temperature_2m > 30:
            factor += 0.20  # Hot weather increases cooling demand
            
        # Precipitation impact
        if self.precipitation > 5:  # Heavy rain
            factor += 0.10  # Increased indoor activity
            
        # Cloud cover impact
        if self.cloud_cover > 80:  # Heavy clouds
            factor += 0.05  # Increased lighting usage
            
        return factor


class OpenMeteoClient:
    """Client for Open Meteo API with Jakarta focus."""
    
    BASE_URL = "https://api.open-meteo.com/v1/forecast"
    
    def __init__(self, latitude: float = -6.2088, longitude: float = 106.8456):
        """
        Initialize Open Meteo client for Jakarta coordinates.
        
        Args:
            latitude: Latitude of location (-6.2088 for Jakarta)
            longitude: Longitude of location (106.8456 for Jakarta)
        """
        self.latitude = latitude
        self.longitude = longitude
        
    def get_current_weather(self) -> WeatherData:
        """
        Fetch current weather data from Open Meteo API.
        
        Returns:
            WeatherData object with current weather metrics
        """
        params = {
            "latitude": self.latitude,
            "longitude": self.longitude,
            "current": "temperature_2m,relative_humidity_2m,precipitation,"
                      "cloud_cover,wind_speed_10m,weather_code,is_day",
            "timezone": "Asia/Jakarta",
            "forecast_days": 1
        }
        
        try:
            response = requests.get(self.BASE_URL, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            current = data.get("current", {})
            
            return WeatherData(
                timestamp=datetime.now(timezone.utc).isoformat(),
                temperature_2m=current.get("temperature_2m", 0.0),
                relative_humidity_2m=current.get("relative_humidity_2m", 0.0),
                precipitation=current.get("precipitation", 0.0),
                cloud_cover=current.get("cloud_cover", 0.0),
                wind_speed_10m=current.get("wind_speed_10m", 0.0),
                weather_code=current.get("weather_code", 0),
                is_day=bool(current.get("is_day", 1))
            )
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch weather data: {e}")
            # Return default data on failure
            return WeatherData(
                timestamp=datetime.now(timezone.utc).isoformat(),
                temperature_2m=27.0,  # Average Jakarta temperature
                relative_humidity_2m=80.0,
                precipitation=0.0,
                cloud_cover=50.0,
                wind_speed_10m=5.0,
                weather_code=1,  # Mainly clear
                is_day=True
            )
    
    def get_hourly_forecast(self, hours: int = 24) -> Dict[str, Any]:
        """
        Fetch hourly weather forecast.
        
        Args:
            hours: Number of hours to forecast (max 168)
            
        Returns:
            Dictionary with hourly forecast data
        """
        params = {
            "latitude": self.latitude,
            "longitude": self.longitude,
            "hourly": "temperature_2m,relative_humidity_2m,precipitation,"
                     "cloud_cover,wind_speed_10m,weather_code,is_day",
            "timezone": "Asia/Jakarta",
            "forecast_days": min(7, hours // 24 + 1)
        }
        
        try:
            response = requests.get(self.BASE_URL, params=params, timeout=10)
            response.raise_for_status()
            return response.json()
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch hourly forecast: {e}")
            return {}


class WeatherEventBuilder:
    """Build weather events for Kafka streaming."""
    
    @staticmethod
    def build_weather_event(weather_data: WeatherData, zone: str = "ID") -> Dict[str, Any]:
        """
        Build standardized weather event for Kafka.
        
        Args:
            weather_data: WeatherData object
            zone: Geographic zone code
            
        Returns:
            Dictionary with weather event structure
        """
        event_id = f"weather:{zone}:{int(datetime.now().timestamp() * 1000)}"
        
        return {
            "event_id": event_id,
            "event_time": weather_data.timestamp,
            "payload_version": "1.0.0",
            "source": "open_meteo",
            "partition_key": zone,
            "stream_type": "weather_telemetry",
            "data": {
                "datetime": weather_data.timestamp,
                "zone": zone,
                "latitude": -6.2088,
                "longitude": 106.8456,
                "temperature_2m": weather_data.temperature_2m,
                "relative_humidity_2m": weather_data.relative_humidity_2m,
                "precipitation": weather_data.precipitation,
                "cloud_cover": weather_data.cloud_cover,
                "wind_speed_10m": weather_data.wind_speed_10m,
                "weather_code": weather_data.weather_code,
                "is_day": weather_data.is_day,
                "weather_factor": weather_data.weather_factor
            }
        }


# Helper function for easy integration
def get_weather_context() -> Dict[str, Any]:
    """Get current weather context for electricity forecasting."""
    client = OpenMeteoClient()
    weather_data = client.get_current_weather()
    
    return {
        "timestamp": weather_data.timestamp,
        "temperature": weather_data.temperature_2m,
        "humidity": weather_data.relative_humidity_2m,
        "precipitation": weather_data.precipitation,
        "cloud_cover": weather_data.cloud_cover,
        "weather_factor": weather_data.weather_factor,
        "is_day": weather_data.is_day
    }