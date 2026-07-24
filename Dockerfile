# Dockerfile (project root, alongside docker-compose.yml)
FROM apache/airflow:3.3.0

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt