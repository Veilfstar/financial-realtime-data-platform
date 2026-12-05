FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.115.12 uvicorn==0.34.3 "psycopg[binary]==3.2.9" PyMySQL==1.1.1
COPY api/main.py api/cases.py api/bootstrap_cases.py ./
COPY schema/ ./schema/
COPY --from=flink_rules /risk_rules.py ./
ARG FINANCIAL_RELEASE_SHA=local
LABEL org.opencontainers.image.revision=$FINANCIAL_RELEASE_SHA
USER 10001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
