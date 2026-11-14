"""STUB producer - ganti dengan implementasi asli.
Kontrak health check: sentuh /tmp/healthy di setiap iterasi loop yang sehat."""
import pathlib
import time

HEARTBEAT = pathlib.Path("/tmp/healthy")

while True:
    HEARTBEAT.touch()
    time.sleep(30)
