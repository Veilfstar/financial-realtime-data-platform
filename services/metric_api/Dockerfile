FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY metrics.json runtime.py publication.py catalog.py main.py registry.py registry.sql ./
ARG FINANCIAL_RELEASE_SHA=local
LABEL org.opencontainers.image.revision=$FINANCIAL_RELEASE_SHA
USER 10001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
