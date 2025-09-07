from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    'owner': 'aresthd',
    'retries': 5,
    'retry_delay': timedelta(minutes=5),
    'email': ['arestcode@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': True,
}


with DAG(
    dag_id='TEST_dag_email_notification_v01',
    default_args=default_args,
    start_date=datetime(2025, 9, 4),
    schedule_interval='0 0 * * *',  # Cron expression for daily execution at midnight
    # schedule_interval='10 2-4 * * *',  # Cron expression for execution every 10 minutes between 2 AM and 4 AM
    catchup=True,
) as dag:
    task1 = BashOperator(
        task_id='simple_failed_bash_task',
        bash_command='cd non_exist_folder',
    )
    
    task1