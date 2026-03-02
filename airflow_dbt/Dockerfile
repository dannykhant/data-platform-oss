FROM apache/airflow:3.1.7 

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir -r /requirements.txt

COPY ./dags/ /opt/airflow/dags/

ENV DBT_LOG_PATH=/opt/airflow/logs/dbt
RUN mkdir -p /opt/airflow/tmp/dbt_target \
    && mkdir -p /opt/airflow/logs/dbt \
    && chown -R airflow: /opt/airflow/tmp /opt/airflow/logs

USER airflow