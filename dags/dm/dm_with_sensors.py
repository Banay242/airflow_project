import pendulum
import logging
import duckdb

from airflow import DAG
from airflow.models import Connection
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor

logger = logging.getLogger(__name__)

# конфиги дага
OWNER = 'n_bainin'
DAG_ID = 'dm_with_sensors'

# коннекторы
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


def load_dm_layer(**context):
    air_conn = Connection.get_connection_from_secrets(POSTGRES_CONN)

    query = f"""
        INSTALL postgres;
        LOAD postgres;
        ATTACH 'dbname={air_conn.schema} user={air_conn.login} host={air_conn.host} password={air_conn.password}' AS db (TYPE postgres);

        CREATE SCHEMA IF NOT EXISTS db.dm;
        CREATE SCHEMA IF NOT EXISTS db.stg;

        CREATE TABLE IF NOT EXISTS db.dm.dm_count_registered_users
        (
            created_at TIMESTAMP PRIMARY KEY,
            count_registered_users BIGINT
        );

        DROP TABLE IF EXISTS db.stg.stg_count_registered_users;

        CREATE TABLE db.stg.stg_count_registered_users AS
        SELECT
            DATE_TRUNC('day', created_at) AS created_at,
            COUNT(id) AS count_registered_users
        FROM
            db.ods.ods_user
        WHERE
            DATE_TRUNC('day', created_at) = '{context.get("data_interval_start").format("YYYY-MM-DD")}'
        GROUP BY 1;

        DELETE FROM db.dm.dm_count_registered_users
        WHERE created_at IN (SELECT created_at FROM db.stg.stg_count_registered_users);

        INSERT INTO db.dm.dm_count_registered_users
        SELECT
            created_at,
            count_registered_users
        FROM
            db.stg.stg_count_registered_users;

        DROP TABLE db.stg.stg_count_registered_users;
        """

    logging.info("Loading DM layer")

    duckdb.sql(query)

    logging.info("Loaded successfully")


with DAG(
        dag_id=DAG_ID,
        schedule='0 */6 * * *',
        default_args=args,
        start_date=pendulum.datetime(2026, 5, 20),
        description=SHORT_DESCRIPTION,
        catchup=True,
        max_active_runs=1,
        tags=['dm']
) as dag:
    start_task = EmptyOperator(
        task_id='start',
    )

    sensor_ods_users_dwh_task = ExternalTaskSensor(
        task_id='sensor_ods_users_dwh',
        external_dag_id='ods__users_to_dwh__daily',
        mode='reschedule',
        poke_interval=60,
        timeout=3600
    )

    load_dm_layer_task = PythonOperator(
        task_id='load_dm_layer',
        python_callable=load_dm_layer
    )

    end_task = EmptyOperator(
        task_id='end',
    )

    start_task >> sensor_ods_users_dwh_task >> load_dm_layer_task >> end_task