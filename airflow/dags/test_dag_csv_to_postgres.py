from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
import sys
import os
# sys.path.append('/opt/airflow/script')  # tambahkan ini
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from script.save_crawler import load_csv_to_postgres


default_args = {
    'owner': 'aresthd',
    'retries': 5,    
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='TEST_dag_csv_to_postgres_v01',
    default_args=default_args,
    schedule_interval='0 0 * * *',
    start_date=datetime(2025, 8, 25),
    catchup=True,
) as dag:
    task1 = PythonOperator(
        task_id='insert_into_table',
        python_callable=load_csv_to_postgres,
    )
    
    # task1 = PostgresOperator(
    #     task_id='create_postgre_stable',
    #     postgres_conn_id='postgres_localhost',
    #     sql="""
    #         CREATE TABLE IF NOT EXISTS dag_runs (
    #             dt date,
    #             dag_id character varying(250),
    #             run_id character varying(250),
    #             primary key (dt, dag_id)
    #         );
    #     """
    # )
    
    # task2 = PostgresOperator(   
    #     task_id='insert_into_table',
    #     postgres_conn_id='postgres_localhost',
    #     sql="""
    #         INSERT INTO dag_runs (dt, dag_id, run_id)
    #         VALUES ('{{ ds }}', '{{ dag.dag_id }}', '{{ dag_run.run_id }}');
    #     """
    # )
    
    # task3 = PostgresOperator(   
    #     task_id='delete_data_from_table',
    #     postgres_conn_id='postgres_localhost',
    #     sql="""
    #         DELETE FROM dag_runs WHERE dt = '{{ ds }}' AND dag_id = '{{ dag.dag_id }}';
    #     """
    # )
    
    task1
    # task1 >> task3 >> task2
    