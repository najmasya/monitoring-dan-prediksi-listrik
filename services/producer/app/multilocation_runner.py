#!/usr/bin/env python3
"""
Runner for 1-minute interval multi-location weather streaming.
This script runs the Open Meteo multi-location producer with optimized
rate limiting for high-frequency real-time streaming.
"""

import asyncio
import time
import logging
import sys
from datetime import datetime, timezone
from typing import Dict, Optional
import requests

from .multilocation_producer import MultiLocationProducer, get_settings
from .config import Settings

logger = logging.getLogger("multilocation_runner")

class RateLimitedMultiLocationRunner:
    """Runner with rate limiting and exponential backoff for 1-minute streaming."""
    
    def __init__(self, settings: Optional[Settings] = None):
        self.settings = settings or get_settings()
        self.producer = MultiLocationProducer(settings)
        
        # Rate limiting configuration for 1-minute intervals
        self.interval_seconds = self.settings.weather_poll_interval  # 60 seconds
        self.max_retries = 3
        self.backoff_factor = 2.0
        self.request_timeout = self.settings.weather_poll_timeout if hasattr(self.settings, 'weather_poll_timeout') else 10
        
        # API usage tracking
        self.api_calls = 0
        self.api_errors = 0
        self.start_time = None
        
    def check_api_rate_limit(self) -> bool:
        """
        Check Open Meteo API rate limits.
        Open Meteo has generous rate limits but we should still be respectful.
        
        Returns:
            bool: True if we should proceed, False if we should wait
        """
        # Open Meteo allows ~10,000 calls/day for free tier
        # With 1-minute intervals: 1440 calls/day maximum
        # We're well within limits
        
        # Additional safety: if we have too many errors, increase interval
        if self.api_errors > 10 and self.api_calls > 0:
            error_rate = self.api_errors / self.api_calls
            if error_rate > 0.2:  # 20% error rate
                logger.warning(f"High error rate {error_rate:.1%}, considering longer interval")
                return False
        
        return True
    
    def handle_api_error(self, error: Exception, attempt: int) -> float:
        """Handle API errors with exponential backoff."""
        self.api_errors += 1
        
        if isinstance(error, requests.exceptions.Timeout):
            logger.warning(f"API timeout on attempt {attempt}")
            wait_time = self.backoff_factor ** attempt * 5  # Start with 5s
        elif isinstance(error, requests.exceptions.ConnectionError):
            logger.warning(f"Connection error on attempt {attempt}")
            wait_time = self.backoff_factor ** attempt * 10  # Start with 10s
        else:
            logger.error(f"API error on attempt {attempt}: {error}")
            wait_time = self.backoff_factor ** attempt * 15  # Start with 15s
            
        return min(wait_time, 300)  # Max 5 minute backoff
    
    def run_with_retry(self) -> Optional[Dict]:
        """Run streaming cycle with retry logic."""
        for attempt in range(self.max_retries):
            try:
                self.api_calls += 1
                result = self.producer.run_streaming_cycle()
                
                # Reset error count on success
                if attempt > 0:
                    self.api_errors = max(0, self.api_errors - 1)
                    
                return result
                
            except requests.exceptions.RequestException as e:
                if attempt < self.max_retries - 1:
                    wait_time = self.handle_api_error(e, attempt)
                    logger.info(f"Retrying in {wait_time}s... (attempt {attempt + 1}/{self.max_retries})")
                    time.sleep(wait_time)
                else:
                    logger.error(f"Failed after {self.max_retries} attempts: {e}")
                    return None
                    
            except Exception as e:
                logger.error(f"Unexpected error on attempt {attempt + 1}: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(self.backoff_factor ** attempt * 5)
                else:
                    return None
                    
        return None
    
    def calculate_next_interval(self, processing_time: float) -> float:
        """Calculate adjusted interval to maintain 1-minute frequency."""
        base_interval = self.interval_seconds
        
        # If processing took too long, reduce wait time
        if processing_time > base_interval * 0.5:  # Took more than 30 seconds
            # Try to maintain 1-minute cycle by reducing wait
            wait_time = max(1.0, base_interval - processing_time)
            logger.warning(f"Processing took {processing_time:.1f}s, reducing wait to {wait_time:.1f}s")
            return wait_time
            
        # Normal case: wait for remainder of 1-minute interval
        wait_time = base_interval - processing_time
        return wait_time
    
    def run_continuous_streaming(self, hours: Optional[float] = None):
        """Run continuous streaming with precise 1-minute intervals."""
        logger.info("=" * 60)
        logger.info("1-MINUTE MULTI-LOCATION WEATHER STREAMING")
        logger.info(f"Interval: {self.interval_seconds} seconds")
        logger.info(f"Locations: Jakarta, Surabaya, Medan, Makassar")
        logger.info("=" * 60)
        
        self.start_time = time.time()
        cycles = 0
        max_cycles = None
        
        if hours:
            # Calculate max cycles based on hours
            max_cycles = int(hours * 3600 / self.interval_seconds)
            logger.info(f"Running for {hours} hours (~{max_cycles} cycles)")
        
        try:
            while True:
                cycle_start = time.time()
                cycles += 1
                
                logger.info(f"[Cycle {cycles}] Starting at {datetime.now().strftime('%H:%M:%S')}")
                
                # Check rate limits
                if not self.check_api_rate_limit():
                    logger.warning("Rate limit check failed, waiting 30s...")
                    time.sleep(30)
                    continue
                
                # Run streaming cycle with retry
                result = self.run_with_retry()
                
                # Calculate processing time and next interval
                processing_time = time.time() - cycle_start
                
                if result:
                    logger.info(f"[Cycle {cycles}] Success: {result['published_locations']}/4 locations, "
                              f"national_factor={result['national_factor']}")
                else:
                    logger.warning(f"[Cycle {cycles}] Failed to get weather data")
                
                # Check if we should stop
                if max_cycles and cycles >= max_cycles:
                    logger.info(f"Reached maximum cycles: {max_cycles}")
                    break
                
                # Calculate and wait for next cycle
                wait_time = self.calculate_next_interval(processing_time)
                
                if wait_time > 0:
                    logger.info(f"[Cycle {cycles}] Next cycle in {wait_time:.1f}s")
                    time.sleep(wait_time)
                else:
                    logger.warning(f"[Cycle {cycles}] Processing exceeded interval, starting immediately")
                
                # Log statistics every 10 cycles
                if cycles % 10 == 0:
                    elapsed = time.time() - self.start_time
                    avg_cycle = elapsed / cycles
                    logger.info(f"[Stats] Cycles: {cycles}, Avg cycle: {avg_cycle:.1f}s, "
                              f"API calls: {self.api_calls}, Errors: {self.api_errors}")
                    
        except KeyboardInterrupt:
            logger.info("\nStreaming interrupted by user")
        except Exception as e:
            logger.error(f"Streaming runner error: {e}")
        finally:
            # Final statistics
            if self.start_time:
                elapsed = time.time() - self.start_time
                logger.info("=" * 60)
                logger.info("STREAMING COMPLETED")
                logger.info(f"Total cycles: {cycles}")
                logger.info(f"Total time: {elapsed:.1f}s ({elapsed/3600:.2f} hours)")
                logger.info(f"Average interval: {elapsed/cycles:.1f}s")
                logger.info(f"API calls: {self.api_calls}")
                logger.info(f"API errors: {self.api_errors}")
                if self.api_calls > 0:
                    logger.info(f"Error rate: {self.api_errors/self.api_calls:.1%}")
                logger.info("=" * 60)


def main():
    """Main entry point for 1-minute streaming runner."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description="1-Minute Multi-Location Weather Streaming Runner"
    )
    parser.add_argument("--hours", type=float, default=None,
                       help="Run for specified hours (default: run indefinitely)")
    parser.add_argument("--interval", type=float, default=None,
                       help="Override streaming interval in seconds")
    parser.add_argument("--verbose", "-v", action="store_true",
                       help="Enable verbose logging")
    
    args = parser.parse_args()
    
    # Configure logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="[%(asctime)s] %(levelname)s [%(name)s]: %(message)s",
        datefmt="%H:%M:%S"
    )
    
    # Get settings and optionally override interval
    settings = get_settings()
    if args.interval:
        settings = Settings(
            weather_poll_interval=args.interval,
            # Copy other settings as needed
            maps_api_key=settings.maps_api_key,
            maps_base_url=settings.maps_base_url,
            # ... add other required fields
        )
    
    # Create and run runner
    runner = RateLimitedMultiLocationRunner(settings)
    runner.run_continuous_streaming(hours=args.hours)


if __name__ == "__main__":
    main()