FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
COPY extractor/requirements.txt /tmp/extractor.txt
COPY dbt/requirements.txt /tmp/dbt.txt
RUN pip install --no-cache-dir -r /tmp/extractor.txt -r /tmp/dbt.txt
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python", "/runner/runner.py"]
