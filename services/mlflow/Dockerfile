
FROM python:3.11-slim

RUN pip install --no-cache-dir \
    mlflow==2.17.2 \
    SQLAlchemy==2.0.36 \
    psycopg2-binary \
    boto3

EXPOSE 5000

CMD ["sh", "-c", "mlflow server --host 0.0.0.0 --port 5000 --backend-store-uri \"$MLFLOW_BACKEND_URI\" --artifacts-destination s3://mlflow/ --serve-artifacts"]
