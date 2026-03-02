from datetime import datetime
from airflow import DAG, settings
from airflow.decorators import task

from custom_operators.dbt_operator import DbtCoreOperator
from scripts.ingest_nyc_yellow_trips import ingest_to_nessie_iceberg


DBT_PROJECT_PATH = f"{settings.DAGS_FOLDER}/dbt_trino"

with DAG(    
    dag_id="nyc_yellow_trips_dag",
    description="DAG to process NYC yellow taxi trip data",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=False,
    tags=['data-platform', 'nyc-yellow-trips'],
) as dag:
    
    @task
    def ingest_data(ds=None):
        print("Extracting data from nyc yellow taxi trips...")
        _ = ingest_to_nessie_iceberg(execution_date=ds)

    dbt_seed_task = DbtCoreOperator(
        task_id="dbt_seed",
        dbt_project_dir=DBT_PROJECT_PATH,
        dbt_profiles_dir=DBT_PROJECT_PATH,
        dbt_command="seed",
        full_refresh=True
    )

    dbt_run_task = DbtCoreOperator(
        task_id="dbt_run",
        dbt_project_dir=DBT_PROJECT_PATH,
        dbt_profiles_dir=DBT_PROJECT_PATH,
        dbt_command="run",
        full_refresh=False
    )

    # task dependencies
    extract_and_load_task = ingest_data()
    extract_and_load_task >> dbt_seed_task >> dbt_run_task
