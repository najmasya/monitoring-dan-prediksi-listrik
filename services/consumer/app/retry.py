from __future__ import annotations

import functools
import logging
import random
import time
from typing import Any, Callable, TypeVar

logger = logging.getLogger("retry_helper")

T = TypeVar("T")

def call_with_retry(
    func: Callable[..., T],
    *args: Any,
    max_retries: int = 3,
    base_delay: float = 0.5,
    backoff_factor: float = 2.0,
    jitter: bool = True,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
    on_retry: Callable[[int, Exception, float], None] | None = None,
    **kwargs: Any,
) -> T:

    attempt = 1
    while True:
        try:
            return func(*args, **kwargs)
        except retryable_exceptions as exc:
            if attempt >= max_retries:
                logger.error(
                    "Percobaan eksekusi gagal setelah %d kali retry: %s",
                    max_retries,
                    exc,
                )
                raise exc

            delay = base_delay * (backoff_factor ** (attempt - 1))
            if jitter:
                delay += random.uniform(0.01, 0.1)

            logger.warning(
                "Percobaan ke-%d gagal (%s). Melakukan retry dalam %.2f detik...",
                attempt,
                exc,
                delay,
            )

            if on_retry:
                try:
                    on_retry(attempt, exc, delay)
                except Exception:
                    pass

            time.sleep(delay)
            attempt += 1
