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

default_args = {
    'owner': 'aresthd',
    'retries': 3,    
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='DEV_dag_crawler_v04',
    default_args=default_args,
    schedule_interval='0 0 * * *',
    start_date=datetime(2025, 8, 25),
    catchup=False,
) as dag:
    crawling_tweets = DockerOperator(
        task_id='crawling_tweets',
        # docker_url="unix://var/run/docker.sock",  # Use the default Docker socket
        docker_url="tcp://docker-socket-proxy:2375",  # Use the default Docker socket (Apabila menggunakan Airflow di Docker)
        api_version='auto',  # Use 'auto' to let Docker select the appropriate API version
        auto_remove=True,  # Remove the container when the task completes
        image='app-ctd:3.0',  # Replace with your Docker image and tag
        container_name="crawler_tweets",
        environment={
            'MINIO_ENDPOINT': 'host.docker.internal:9000',
            'MINIO_ACCESS_KEY_ID': 'eusjVTfD4arPjGIWAlvV',
            'MINIO_SECRET_ACCESS_KEY': 'xyEH4owdbqrO5FdsU0OI7NKU1aPsSlXbt4J3H5HV',
            'MINIO_BUCKET_NAME': 'sentifyflow-bucket',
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



