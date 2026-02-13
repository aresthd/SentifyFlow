import os
import sys
from airflow import DAG
# from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta

# sys.path.append('/opt/airflow/script')  # tambahkan ini
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from script.crawler import check_creds, insert_db, export_minio
from script.helpers import (
    load_catalog,
    setup_logging,
    load_credentials
)

WORKING_DIR = os.path.join(os.path.dirname(__file__), "..") 
CONFIG_PATH = os.path.join(WORKING_DIR, 'config/config.yml')
# CREDENTIAL_PATH = os.path.join(WORKING_DIR, 'config/credential.json')
CONFIG_NAME = 'crawler'

config = load_catalog(CONFIG_PATH)
log = setup_logging(WORKING_DIR, config, CONFIG_NAME, config[CONFIG_NAME]["logging"]["filename"])
check_task_id = config[CONFIG_NAME]['tasks']['task1']['task_id']
# credentials = load_credentials(log, CREDENTIAL_PATH)
# credentials = load_credentials(
#     log,
#     s3_conn_id=config["minio"]["connection_id"],
#     bucket_name=config["minio"]["bucket_name"],
#     object_name=config["minio"]["credentials_object"],
# )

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
    dag_id=config[CONFIG_NAME].get("dag_id", "DEV_dag_crawler"),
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
    
    crawling_tweets = DockerOperator(
        task_id=config[CONFIG_NAME]['tasks']['task2']['task_id'],
        # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
        docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        # docker_url = credentials.get("DOCKER_URL", "tcp://docker-socket-proxy:2375"),  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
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

            # "MINIO_ENDPOINT": credentials.get("MINIO_ENDPOINT", ""),
            # "MINIO_ACCESS_KEY_ID": credentials.get("MINIO_ACCESS_KEY_ID", ""),
            # "MINIO_SECRET_ACCESS_KEY": credentials.get("MINIO_SECRET_ACCESS_KEY", ""),
            # "MINIO_BUCKET_NAME": credentials.get("MINIO_BUCKET_NAME", ""),
        },  # Set environment variables inside the contain
        command=config[CONFIG_NAME]['tasks']['task2']['command'],  # Replace with the command you want to run inside the container
        # mount_tmp_dir=False,
        # network_mode='bridge',  # Specify the network mode if needed
        # volumes=['/host/path:/container/path'],  # Mount volumes if needed
        dag=dag,
    )
    
    finding_username = DockerOperator(
        task_id=config[CONFIG_NAME]['tasks']['task3']['task_id'],
        # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
        docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        # docker_url = credentials.get("DOCKER_URL", "tcp://docker-socket-proxy:2375"),  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        # docker_url=f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['DOCKER_URL'] }}}}",
        api_version='auto',  # Use 'auto' to let Docker select the appropriate API version
        auto_remove=True,  # Remove the container when the task completes
        image=config[CONFIG_NAME]['tasks']['task3']['docker_image'],  # Replace with your Docker image and tag
        container_name=config[CONFIG_NAME]['tasks']['task3']['container_name'],
        environment={
            # 'EVENT_DATE': "{{ data_interval_start.in_timezone('Asia/Jakarta') | ds }} {{ data_interval_start.in_timezone('Asia/Jakarta') | ts_nodash[8:14] }}",
            'EVENT_DATE': "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%Y-%m-%d') }}",
            'EVENT_TIME': "{{ data_interval_start.in_timezone('Asia/Jakarta').strftime('%H%M%S') }}",
            # Ambil dari XCom check_credentials
            "MINIO_ENDPOINT": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_ENDPOINT'] }}}}",
            "MINIO_ACCESS_KEY_ID": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_ACCESS_KEY_ID'] }}}}",
            "MINIO_SECRET_ACCESS_KEY": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_SECRET_ACCESS_KEY'] }}}}",
            "MINIO_BUCKET_NAME": f"{{{{ ti.xcom_pull(task_ids='{check_task_id}')['MINIO_BUCKET_NAME'] }}}}",

            # "MINIO_ENDPOINT": credentials.get("MINIO_ENDPOINT", ""),
            # "MINIO_ACCESS_KEY_ID": credentials.get("MINIO_ACCESS_KEY_ID", ""),
            # "MINIO_SECRET_ACCESS_KEY": credentials.get("MINIO_SECRET_ACCESS_KEY", ""),
            # "MINIO_BUCKET_NAME": credentials.get("MINIO_BUCKET_NAME", ""),
        },  # Set environment variables inside the contain
        command=config[CONFIG_NAME]['tasks']['task3']['command'],  # Replace with the command you want to run inside the container
        # mount_tmp_dir=False,
        # network_mode='bridge',  # Specify the network mode if needed
        # volumes=['/host/path:/container/path'],  # Mount volumes if needed
        dag=dag,
    )
    
    insert_tweets = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task4']['task_id'],
        python_callable=insert_db,
        dag=dag,
        provide_context=True,
    )
    
    export_raw_tweets = PythonOperator(
        task_id=config[CONFIG_NAME]['tasks']['task5']['task_id'],
        python_callable=export_minio,
        dag=dag,
        provide_context=True,
    )

    check_credentials >> crawling_tweets >> finding_username >> insert_tweets >> export_raw_tweets




