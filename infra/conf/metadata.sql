\set ON_ERROR_STOP on
\getenv airflow_pass AIRFLOW_DB_PASSWORD
\getenv hive_pass METASTORE_DB_PASSWORD
\getenv ml_pass ML_DB_PASSWORD
\getenv hub_pass DATAHUB_DB_PASSWORD
CREATE ROLE airflow LOGIN PASSWORD :'airflow_pass';
CREATE ROLE hive LOGIN PASSWORD :'hive_pass';
CREATE ROLE ml LOGIN PASSWORD :'ml_pass';
CREATE ROLE datahub LOGIN PASSWORD :'hub_pass';
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE metastore OWNER hive;
CREATE DATABASE mlflow OWNER ml;
CREATE DATABASE feast OWNER ml;
CREATE DATABASE datahub OWNER datahub;
REVOKE CONNECT ON DATABASE airflow, metastore, mlflow, feast, datahub FROM PUBLIC;
GRANT CONNECT ON DATABASE airflow TO airflow;
GRANT CONNECT ON DATABASE metastore TO hive;
GRANT CONNECT ON DATABASE mlflow, feast TO ml;
GRANT CONNECT ON DATABASE datahub TO datahub;
