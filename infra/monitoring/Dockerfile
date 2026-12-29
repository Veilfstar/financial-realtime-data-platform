FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY export_native.py ./
ARG FINANCIAL_RELEASE_SHA=local
LABEL org.opencontainers.image.revision=$FINANCIAL_RELEASE_SHA
USER 10001
CMD ["python", "export_native.py"]
