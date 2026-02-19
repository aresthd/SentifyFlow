import os
import sys
import csv
import pandas as pd
from pathlib import Path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook



from .helpers import (
    load_catalog,
    setup_logging,
    load_credentials,
    validate_credentials
)


# Fungsi untuk check credentials
def check_creds(log, config, **kwargs):
    """
    Runtime validation task:
    - fetch credentials from MinIO
    - validate required keys
    - fail if missing
    """

    log.info("Loading credentials for crawler task.")
    credentials = load_credentials(
        log,
        s3_conn_id=config["minio"]["connection_id"],
        bucket_name=config["minio"]["bucket_name"],
        object_name=config["minio"]["credentials_object"],
    )

    required_keys = [
        "DOCKER_URL",
        "MINIO_ENDPOINT",
        "MINIO_ACCESS_KEY_ID",
        "MINIO_SECRET_ACCESS_KEY",
        "MINIO_BUCKET_NAME",
    ]

    try:
        validate_credentials(credentials, required_keys)
        log.info("All required credentials are present.")
    except Exception as e:
        log.error(f"Credential validation failed: {e}")
        raise e

    log.info("Task completed successfully.")
    return credentials

    
# Fungsi untuk insert CSV ke database
def insert_db(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")
    
    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'crawling_data'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')
    
    # Configure the MinIO client with your MinIO server details
    # minio_client = Minio(
    #     os.environ.get('MINIO_ENDPOINT'),  # Replace with your MinIO server address and port
    #     access_key=os.environ.get('MINIO_ACCESS_KEY_ID'),
    #     secret_key=os.environ.get('MINIO_SECRET_ACCESS_KEY'),
    #     secure=False,  # Set to True if using HTTPS
    # )
    # minio_client = Minio(
    #     minio_endpoint,
    #     access_key=minio_key,
    #     secret_key=minio_secret,
    #     secure=False
    # )
    s3_hook = S3Hook(aws_conn_id=config[catalog]['s3hook']['connection_id'])  # connection id didefinisikan di Airflow Connections

    # Define the bucket name and object key for the data.csv file
    # bucket_name = os.environ.get('MINIO_BUCKET_NAME')
    bucket_name = config[catalog]['s3hook']['bucket_name']
    log.info("MinIO client configured.")
    
    keyword = config[catalog]['search']['keyword']
    since = config[catalog]['filter_date']['since']
    until = config[catalog]['filter_date']['until']
    # filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['output']['file_type']}"
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    data_input_key = f"{config[catalog]['s3hook']['directory']}/{filename_input}"
    # log.info(f'Load catalog {catalog}: {config[catalog]}')

    # log.info(f"Data file in MinIO: s3://{bucket_name}/{data_input_key}")
    # Download the data.csv file from MinIO
    try:
        # minio_client.fget_object(bucket_name, data_input_key, data_input_path)
        # s3_hook.download_file(bucket_name=bucket_name, key=data_input_key, filename=data_input_path)
        key_obj = s3_hook.get_key(key=data_input_key, bucket_name=bucket_name)
        if key_obj is None:
            raise FileNotFoundError(f"File '{data_input_key}' not found in bucket '{bucket_name}'")

        # Pastikan direktori tujuan ada
        Path(data_input_path).parent.mkdir(parents=True, exist_ok=True)

        # Simpan ke file lokal
        key_obj.download_file(str(data_input_path))
        
        log.info(f"Downloaded {filename_input} from MinIO: s3://{bucket_name}/{data_input_key}")
    except Exception as e:
        log.error(f"Error downloading {filename_input} from MinIO: {e}")
        raise e

    # Connect to PostgreSQL
    hook = PostgresHook(postgres_conn_id=config[catalog]['database']['connection_id']) 
    conn = hook.get_conn()
    cursor = conn.cursor()
    log.info("Connected to PostgreSQL database.")
    
    # Read file csv
    log.info(f'Data path : {data_input_path}')
    df = pd.read_csv(data_input_path)

    # Insert data per row
    for _, row in df.iterrows():
        query = f"""
            INSERT INTO {config[catalog]['database']['table_name']} (
                file_id, conversation_id_str, created_at, favorite_count, full_text,
                id_str, image_url, in_reply_to_screen_name, lang, location,
                quote_count, reply_count, retweet_count, tweet_url,
                user_id_str, username
            )
            VALUES (
                '{filename_input}',
                '{row["conversation_id_str"]}',
                '{row["created_at"]}',
                {row["favorite_count"]},
                '{row["full_text"].replace("'", "''")}',
                '{row["id_str"]}',
                '{row["image_url"]}',
                '{row["in_reply_to_screen_name"]}',
                '{row["lang"]}',
                '{row["location"]}',
                {row["quote_count"]},
                {row["reply_count"]},
                {row["retweet_count"]},
                '{row["tweet_url"]}',
                '{row["user_id_str"]}',
                '{row["username"]}'
            )
        """
        try:
            cursor.execute(query)
        except Exception as e:
            log.error(f"Failed insert data conversation_id: {row['conversation_id_str']}")
            log.error(f"Error inserting row into database: {e}")

    conn.commit()
    cursor.close()
    conn.close()
    log.info("All data inserted into the database successfully.")
    
    # Delete file csv after insert
    try:
        if os.path.exists(data_input_path):
            os.remove(data_input_path)
            log.info(f"File {data_input_path} have deleted after insert.")
        else:
            log.warning(f"File {data_input_path} not found for deletion.")
    except Exception as e:
        log.error(f"Error deleting file {data_input_path}: {e}")
        raise e


# Function for export to MinIO
def export_minio(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")
    
    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'crawling_data'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')
    
    # Connect to PostgreSQL
    hook = PostgresHook(postgres_conn_id=config[catalog]['database']['connection_id'])
    conn = hook.get_conn()
    cursor = conn.cursor()
    log.info("Connected to PostgreSQL database.")
    
    # Configure the MinIO client with your MinIO server details
    s3_hook = S3Hook(aws_conn_id=config[catalog]['s3hook']['connection_id'])  # connection id didefinisikan di Airflow Connections

    # Define the bucket name and object key for the data.csv file
    bucket_name = config[catalog]['s3hook']['bucket_name']
    log.info("MinIO client configured.")
    
    keyword = config[catalog]['search']['keyword']
    since = config[catalog]['filter_date']['since']
    until = config[catalog]['filter_date']['until']
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_output_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_output))
    data_output_key = f"{config[catalog]['s3hook']['directory']}/{filename_output}"

    # Query data from PostgreSQL db and save into text file
    try:
        query = f"""SELECT * FROM {config[catalog]['database']['table_name']} WHERE file_id = '{filename_input}'"""
        cursor.execute(query)
        log.info(f"Query executed: {query}")
    except Exception as e:
        log.error(f"Error querying data from database: {e}")
        raise e

    # Save query result to csv file
    with open(data_output_path, 'w') as f:
        csv_writer = csv.writer(f)
        csv_writer.writerow([i[0] for i in cursor.description])
        csv_writer.writerows(cursor)

    log.info(f"Data exported to file: {data_output_path}")
    cursor.close()
    conn.close()
    
    # Upload text file to S3 bucket
    try:
        s3_hook.load_file(
            filename=data_output_path,
            key=data_output_key,
            bucket_name=bucket_name,
            replace=True,
        )
        log.info(f"Uploaded {filename_output} to MinIO: s3://{bucket_name}/{data_output_key}")
    except Exception as e:
        log.error(f"Error uploading {filename_output} to MinIO: {e}")
        raise e

    # Delete file csv after upload
    try:
        if os.path.exists(data_output_path):
            os.remove(data_output_path)
            log.info(f"File {data_output_path} have deleted after upload.")
        else:
            log.warning(f"File {data_output_path} not found for deletion.")
    except Exception as e:
        log.error(f"Error deleting file {data_output_path}: {e}")
        raise e