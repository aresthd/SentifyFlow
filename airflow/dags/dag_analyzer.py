import os
import sys
from airflow import DAG
# from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

# sys.path.append('/opt/airflow/script')  # tambahkan ini
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from script.analyzer import (
    check_creds,
    insert_db,
    send_alert,
    listing_file,
    weighting,
    housekeeping_file,
)

from script.helpers import (
    load_catalog,
    setup_logging,
)

WORKING_DIR = os.path.join(os.path.dirname(__file__), "..") 
CONFIG_PATH = os.path.join(WORKING_DIR, 'config/config.yml')
# CREDENTIAL_PATH = os.path.join(WORKING_DIR, 'config/credential.json')
CONFIG_NAME = 'analyzer'

config = load_catalog(CONFIG_PATH)
log = setup_logging(WORKING_DIR, config, CONFIG_NAME, config[CONFIG_NAME]["logging"]["filename"])
# credentials = load_credentials(log, CREDENTIAL_PATH)
check_task_id = config[CONFIG_NAME]['tasks']['task1']['task_id']

log.info(f"Project path: {WORKING_DIR}")
# log.info(f"Config path: {CONFIG_PATH}")
# log.info(f"Credentials path: {CREDENTIAL_PATH}")
log.info(f'Load config {CONFIG_NAME}: {config[CONFIG_NAME]}')
# log.info(f'Load credentials: {credentials}')

default_args = {
    'owner': config[CONFIG_NAME].get("owner", "aresthd"),
    'retries':config[CONFIG_NAME].get("retries", 5),  
    'retry_delay': timedelta(minutes=config[CONFIG_NAME].get("retry_delay", 5),),
}

with DAG(
    dag_id=config[CONFIG_NAME].get("dag_id", "DEV_dag_analyzer"),
    default_args=default_args,
    schedule_interval=config[CONFIG_NAME].get("schedule_interval", "@daily"),
    start_date=datetime.strptime(config[CONFIG_NAME].get("start_date", "2025-01-01"), "%Y-%m-%d"),
    catchup=config[CONFIG_NAME].get("catchup", False),
) as dag:
    check_credentials = PythonOperator(
        task_id=check_task_id,
        python_callable=check_creds,
        op_kwargs={
            "log": log,
            "config": config,
        },
        provide_context=True,
    )
    
    sentiment_tweets = DockerOperator(
        task_id=config[CONFIG_NAME]['tasks']['task2']['task_id'],
        # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
        docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        # docker_url=credentials['DOCKER_URL'],  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        # docker_url=f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['DOCKER_URL'] }}}}",
        api_version='auto',  # Use 'auto' to let Docker select the appropriate API version
        auto_remove=True,  # Remove the container when the task completes
        image=config[CONFIG_NAME]['tasks']['task2']['docker_image'],  # Replace with your Docker image and tag
        container_name=config[CONFIG_NAME]['tasks']['task2']['container_name'],
        environment={
            # 'EVENT_DATE': "{{ data_interval_start.in_timezone('Asia/Jakarta') | ds }} {{ data_interval_start.in_timezone('Asia/Jakarta') | ts_nodash[8:14] }}",
            'EVENT_DATE': "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%Y-%m-%d') }}",
            'EVENT_TIME': "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%H%M%S') }}",

            # Ambil dari XCom check_credentials
            "MINIO_ENDPOINT": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_ENDPOINT'] }}}}",
            "MINIO_ACCESS_KEY_ID": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_ACCESS_KEY_ID'] }}}}",
            "MINIO_SECRET_ACCESS_KEY": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_SECRET_ACCESS_KEY'] }}}}",
            "MINIO_BUCKET_NAME": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_BUCKET_NAME'] }}}}",
    
            # 'MINIO_ENDPOINT': credentials['MINIO_ENDPOINT'],
            # 'MINIO_ACCESS_KEY_ID': credentials['MINIO_ACCESS_KEY_ID'],
            # 'MINIO_SECRET_ACCESS_KEY': credentials['MINIO_SECRET_ACCESS_KEY'],
            # 'MINIO_BUCKET_NAME': credentials['MINIO_BUCKET_NAME'],
        },  # Set environment variables inside the contain
        command=config[CONFIG_NAME]['tasks']['task2']['command'],  # Replace with the command you want to run inside the container
        # network_mode='bridge',  # Specify the network mode if needed
        # volumes=['/host/path:/container/path'],  # Mount volumes if needed
        dag=dag,
    )
    
    import_data = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task3']['task_id'],
        python_callable=listing_file,
        dag=dag,
        provide_context=True,
    )
    
    weighting_sentiment = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task4']['task_id'],
        python_callable=weighting,
        # op_kwargs={
        #     "upstream_task_id": config[CONFIG_NAME]['tasks']['task3']['task_id'],  # import_data task_id
        # },
        dag=dag,
        provide_context=True,
    )
    
    insert_sentiment = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task5']['task_id'],
        python_callable=insert_db,
        dag=dag,
        provide_context=True,
    )
    
    send_alert_summary = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task6']['task_id'],
        python_callable=send_alert,
        dag=dag,
        provide_context=True,
    )
    
    delete_data = PythonOperator (
        task_id=config[CONFIG_NAME]['tasks']['task7']['task_id'],
        python_callable=housekeeping_file,
        dag=dag,
        provide_context=True,
    )
    

    check_credentials >> sentiment_tweets >> import_data >> weighting_sentiment >> insert_sentiment >> send_alert_summary >> delete_data



