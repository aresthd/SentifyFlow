import os
import sys
from airflow import DAG
# from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

# sys.path.append('/opt/airflow/script')  # tambahkan ini
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from script.crawler import insert_db
from script.helpers import (
    load_catalog,
    setup_logging,
    load_credentials,
)

WORKING_DIR = os.path.join(os.path.dirname(__file__), "..") 
CONFIG_PATH = os.path.join(WORKING_DIR, 'config/config.yml')
CREDENTIALS_PATH = os.path.join(WORKING_DIR, 'config/credentials.json')
CONFIG_NAME = 'crawler'

config = load_catalog(CONFIG_PATH)
log = setup_logging(WORKING_DIR, config, CONFIG_NAME, config[CONFIG_NAME]["logging"]["filename"])
credentials = load_credentials(log, CREDENTIALS_PATH)

log.info(f"Project path: {WORKING_DIR}")
# log.info(f"Config path: {CONFIG_PATH}")
# log.info(f"Credentials path: {CREDENTIALS_PATH}")
log.info(f'Load config {CONFIG_NAME}: {config[CONFIG_NAME]}')
# log.info(f'Load credentials: {credentials}')

default_args = {
    'owner': config[CONFIG_NAME].get("owner", "aresthd"),
    'retries':config[CONFIG_NAME].get("retries", 5),  
    'retry_delay': timedelta(minutes=config[CONFIG_NAME].get("retry_delay", 5),),
}

with DAG(
    dag_id=config[CONFIG_NAME].get("dag_id", "DEV_dag_crawler"),
    default_args=default_args,
    schedule_interval=config[CONFIG_NAME].get("schedule_interval", "@daily"),
    start_date=datetime.strptime(config[CONFIG_NAME].get("start_date", "2025-01-01"), "%Y-%m-%d"),
    catchup=config[CONFIG_NAME].get("catchup", False),
) as dag:
    crawling_tweets = DockerOperator(
        task_id='crawling_tweets',
        # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
        # docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        docker_url=credentials['DOCKER_URL'],  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        api_version='auto',  # Use 'auto' to let Docker select the appropriate API version
        auto_remove=True,  # Remove the container when the task completes
        image='app-ctd:3.0',  # Replace with your Docker image and tag
        container_name="crawler_tweets",
        environment={
            'MINIO_ENDPOINT': credentials['MINIO_ENDPOINT'],
            'MINIO_ACCESS_KEY_ID': credentials['MINIO_ACCESS_KEY_ID'],
            'MINIO_SECRET_ACCESS_KEY': credentials['MINIO_SECRET_ACCESS_KEY'],
            'MINIO_BUCKET_NAME': credentials['MINIO_BUCKET_NAME'],
        },  # Set environment variables inside the contain
        command=['python', 'script/crawling_data.py'],  # Replace with the command you want to run inside the container
        # network_mode='bridge',  # Specify the network mode if needed
        # volumes=['/host/path:/container/path'],  # Mount volumes if needed
        dag=dag,
    )
    
    insert_tweets = PythonOperator(
        task_id='insert_tweets',
        python_callable=insert_db,
        dag=dag,
    )
    
    # model_train_and_publish_task = DockerOperator(
    #     task_id='docker_model_train_and_publish_task',
    #     # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
    #     docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
    #     api_version='auto',  # Use 'auto' to let Docker select the appropriate API version
    #     auto_remove=True,  # Remove the container when the task completes
    #     image='regression-training-image:v1.0',  # Replace with your Docker image and tag
    #     container_name="training_my_awesome_model",
    #     environment={
    #         'MINIO_ENDPOINT': 'host.docker.internal:9000',
    #         'MINIO_ACCESS_KEY_ID': 'eusjVTfD4arPjGIWAlvV',
    #         'MINIO_SECRET_ACCESS_KEY': 'xyEH4owdbqrO5FdsU0OI7NKU1aPsSlXbt4J3H5HV',
    #         'MINIO_BUCKET_NAME': 'learn-ml-pipeline',
    #     },  # Set environment variables inside the contain
    #     command=['python', 'train_and_publish.py'],  # Replace with the command you want to run inside the container
    #     # network_mode='bridge',  # Specify the network mode if needed
    #     # volumes=['/host/path:/container/path'],  # Mount volumes if needed
    #     dag=dag,
    # )

    crawling_tweets >> insert_tweets



