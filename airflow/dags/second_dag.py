from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner' : 'aresthd',
    'retries' : 5,
    'retry_delay' : timedelta(minutes=5)
}

# DAG Run
with DAG(
    dag_id = 'TEST_second_dag_v01',
    default_args = default_args,
    description = 'This is my second dag that i write',
    start_date = datetime(2025, 8, 5),
    # schedule = '@daily',
    schedule_interval='0 0 * * *',  # Cron expression for daily execution at midnight
    catchup=True, # Set to False to disable backfilling
) as dag:
    # Task instance (Bash Operator)
    task1 = BashOperator(
        task_id = 'first_task',
        bash_command = 'echo hello world, this is the first task!'
    )
    
    task2 = BashOperator(
        task_id = 'second_task',
        bash_command = 'echo hey, i am task2 and will be running after task1!'
    )
    
    task3 = BashOperator(
        task_id = 'third_task',
        bash_command = 'echo hello, i am task3 and will be running after task1!'
    )
    
    # Task Dependency Method 1
    # task1.set_downstream(task2)
    # task1.set_downstream(task3)
    
    # Task Dependency Method 2
    # task1 >> task2
    # task1 >> task3
    
    # Task Dependency Method 3
    task1 >> [task2, task3]