FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.142.2 pydantic==2.14.4 uvicorn==0.34.3 \
    trino==0.336.0 PyMySQL==1.1.1 "psycopg[binary]==3.3.9" boto3==1.44.12 prometheus_client==0.24.1
COPY catalog.py main.py registry.py registry.sql ./
ARG FINANCIAL_RELEASE_SHA=local
LABEL org.opencontainers.image.revision=$FINANCIAL_RELEASE_SHA
USER 10001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
