FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app/libs:/app
WORKDIR /app
COPY services/stream_producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY libs /app/libs
COPY services/stream_producer/app /app/app
RUN useradd -r -u 1001 appuser
USER appuser
CMD ["python", "-m", "app.main"]
