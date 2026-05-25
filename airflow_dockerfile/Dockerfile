FROM apache/airflow:3.2.1

USER root
COPY airflow_dockerfile/requirements.txt /opt/airflow/requirements.txt

USER airflow
RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt