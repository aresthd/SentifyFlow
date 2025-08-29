import os
import sys
import pandas as pd
from pathlib import Path
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook



from .helpers import (
    load_catalog,
    setup_logging,
    load_credentials,
)

# Fungsi untuk insert CSV ke database
def insert_db():
    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'crawling_data'
    config = load_catalog(CATALOG_FILE)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    log.info(f"Project path: {WORKING_DIR}")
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
    data_filename = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['output']['file_type']}"
    data_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], data_filename))
    data_key = f"{config[catalog]['output']['directory']}/{data_filename}"
    # log.info(f'Load catalog {catalog}: {config[catalog]}')
    log.info(f'Data path : {data_path}')

    # log.info(f"Data file in MinIO: s3://{bucket_name}/{data_key}")
    # Download the data.csv file from MinIO
    try:
        # minio_client.fget_object(bucket_name, data_key, data_path)
        # s3_hook.download_file(bucket_name=bucket_name, key=data_key, filename=data_path)
        key_obj = s3_hook.get_key(key=data_key, bucket_name=bucket_name)
        if key_obj is None:
            raise FileNotFoundError(f"File '{data_key}' not found in bucket '{bucket_name}'")

        # Pastikan direktori tujuan ada
        Path(data_path).parent.mkdir(parents=True, exist_ok=True)

        # Simpan ke file lokal
        key_obj.download_file(str(data_path))
        
        log.info(f"Downloaded data.csv from MinIO: s3://{bucket_name}/{data_key}")
    except Exception as e:
        log.error(f"Error downloading data.csv from MinIO: {e}")

    # Connect to PostgreSQL
    hook = PostgresHook(postgres_conn_id=config[catalog]['database']['connection_id']) 
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Read file csv
    df = pd.read_csv(data_path)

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
                '{data_filename}',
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
        if os.path.exists(data_path):
            os.remove(data_path)
            log.info(f"File {data_path} have deleted after insert.")
        else:
            log.warning(f"File {data_path} not found for deletion.")
    except Exception as e:
        log.error(f"Error deleting file {data_path}: {e}")
