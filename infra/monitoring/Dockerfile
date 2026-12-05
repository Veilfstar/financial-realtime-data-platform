FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir prometheus_client==0.24.1 confluent-kafka==2.16.2 \
    "psycopg[binary]==3.3.9" PyMySQL==1.1.1
COPY export_native.py ./
ARG FINANCIAL_RELEASE_SHA=local
LABEL org.opencontainers.image.revision=$FINANCIAL_RELEASE_SHA
USER 10001
CMD ["python", "export_native.py"]
