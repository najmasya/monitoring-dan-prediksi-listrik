FROM python:3.11-slim
RUN pip install --no-cache-dir mlflow==2.17.2 sqlalchemy==2.0.36 psycopg2-binary==2.9.10 boto3==1.35.80
RUN useradd -m mlflow
USER mlflow
EXPOSE 5000
