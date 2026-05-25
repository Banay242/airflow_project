import pendulum
import logging
import time
import duckdb
import uuid
import pandas as pd


from faker import Faker
from random import randint

from airflow import DAG
from airflow.models import Connection
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from opentelemetry.context import contextvars_context

logger = logging.getLogger(__name__)

# конфиги дага
OWNER = 'n_bainin'
DAG_ID = 'ods__users_to_dwh__daily'

#коннекторы
POSTGRES_CONN = "postgres_dwh"

LONG_DESCRIPTION = """
"""

SHORT_DESCRIPTION = ""

args = {
    'owner': OWNER,
    'retries': 3,
    'retry_delay': pendulum.duration(hours=1)
}

logger = logging.getLogger(__name__)

def load_ods_layer(**context):

    fake = Faker(locale="ru_RU")

    air_conn = Connection.get_connection_from_secrets(POSTGRES_CONN)

    list_of_dict = []
    for _ in range(randint(1, 100)):
        dict_ = {
            "id": uuid.uuid4(),
            "created_at": context.get("data_interval_start"),
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "middle_name": fake.first_name(),
            "email": fake.email()
        }

        list_of_dict.append(dict_)

    df = pd.DataFrame(list_of_dict)

    logger.info(f"Data sixe: {df.shape}")
    logger.info(f"Uploading for {context.get('data_interval_start')}")

    query = f"""
        INSTALL postgres;
        LOAD postgres;
        ATTACH 'dbname={air_conn.schema} user={air_conn.login} host={air_conn.host} password={air_conn.password}' AS db (TYPE postgres);
        
        CREATE SCHEMA IF NOT EXISTS db.ods;

        CREATE TABLE IF NOT EXISTS db.ods.ods_user
        (
            id UUID PRIMARY KEY,
            created_at TIMESTAMP,
            first_name VARCHAR,
            last_name VARCHAR,
            middle_name VARCHAR,
            email VARCHAR
        );

        INSERT INTO db.ods.ods_user SELECT * FROM df;
    """

    duckdb.sql(query)

    logging.info("ODS loaded success")


with DAG(
    dag_id=DAG_ID,
    default_args=args,
    start_date = pendulum.datetime(2026, 5, 24, tz='Europe/Moscow'),
    schedule='0 */6 * * *',
    catchup=True,
    description=SHORT_DESCRIPTION,
    tags=['ods'],
    max_active_runs=1
) as dag:
    dag.doc_md = LONG_DESCRIPTION

    start_task = EmptyOperator(task_id='start_task')

    load_ods_layer_task = PythonOperator(
        task_id='load_ods_layer',
        python_callable=load_ods_layer
    )

    end_task = EmptyOperator(task_id='end_task')

    start_task >> load_ods_layer_task >> end_task