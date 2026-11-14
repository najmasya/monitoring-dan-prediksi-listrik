FROM prefecthq/prefect:3-python3.11
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/libs:/app
WORKDIR /app
COPY services/ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY libs /app/libs
COPY services/ingestion/flows /app/flows
CMD ["python", "-m", "flows.serve"]
