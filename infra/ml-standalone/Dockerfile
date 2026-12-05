# Reuse the already built Airflow Spark client and Feast training environment.
FROM fraud/airflow:2.10.5
USER airflow
RUN python -m pip install --no-cache-dir --target /home/airflow/standalone-deps matplotlib==3.10.7 confluent-kafka==2.11.1
ENV PATH=/opt/venvs/feast/bin:$PATH \
    PYTHONPATH=/opt/ml:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/home/airflow/standalone-deps \
    FEAST_REPO=/opt/ml/feature_repo
WORKDIR /opt/ml
ENTRYPOINT ["/opt/venvs/feast/bin/python"]
CMD ["/opt/ml/tools/train_local.py"]
