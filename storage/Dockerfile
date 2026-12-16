FROM python:3.11-slim-bookworm
WORKDIR /opt/atmosiq/storage
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
CMD ["python", "-u", "kafka_to_minio.py"]
