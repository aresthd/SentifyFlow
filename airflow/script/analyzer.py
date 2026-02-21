import math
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
    summarize_sentiment,
    build_summary_message,
    send_email,
    send_telegram,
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


# Function to import temp file labeled
def listing_file(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")

    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')

    catalog = 'sentiment_analysis'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')

    # Load config of catalog
    keyword = config[catalog]['input']['keyword']
    since = config[catalog]['input']['filter_date']['since']
    until = config[catalog]['input']['filter_date']['until']
    # filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['input']['file_type']}"
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    data_input_key = f"{config[catalog]['s3hook']['directory']}/{filename_input}"
    
    # Config MinIO S3 Hook
    s3_hook = S3Hook(aws_conn_id=config[catalog]['s3hook']['connection_id'])  # connection id didefinisikan di Airflow Connections
    bucket_name = config[catalog]['s3hook']['bucket_name']
    log.info("MinIO client configured.")

    # Download the data labeled file from MinIO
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



# Function to insert CSV into database
def weighting(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")

    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'sentiment_analysis'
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

    # Config MinIO S3 Hook
    s3_hook = S3Hook(aws_conn_id=config[catalog]['s3hook']['connection_id'])  # connection id didefinisikan di Airflow Connections
    bucket_name = config[catalog]['s3hook']['bucket_name']
    log.info("MinIO client configured.")

    keyword = config[catalog]['input']['keyword']
    since = config[catalog]['input']['filter_date']['since']
    until = config[catalog]['input']['filter_date']['until']
    # filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['input']['file_type']}"
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    data_input_key = f"{config[catalog]['s3hook']['directory']}/{filename_input}"

    filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_output_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_output))
    data_output_key = f"{config[catalog]['s3hook']['directory']}/{filename_output}"

    if not os.path.exists(data_input_path):
        raise FileNotFoundError(f"File not found: {data_input_path}")
    
    # Read file csv
    try:
        df = pd.read_csv(data_input_path)
        log.info(f'Load data labeled: {data_input_path}')
    except Exception as e:
        log.error(f"Error loading data labeled from {data_input_path}: {e}")
        raise e
    
    # Pastikan kolom ada
    required_cols = ["retweet_count", "quote_count", "reply_count", "favorite_count"]
    for col in required_cols:
        if col not in df.columns:
            log.warning(f"[weighting] Column {col} not found, create default 0.")
            df[col] = 0
    
    # Convert NaN -> 0
    for col in required_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    
    # Calculate engagement score and weight
    try:
        df["engagement_score"] = (
            (3.0 * df["retweet_count"]) +
            (2.0 * df["quote_count"]) +
            (1.5 * df["reply_count"]) +
            (1.0 * df["favorite_count"])
        )

        df["weight"] = df["engagement_score"].apply(
            lambda x: round(float(math.log1p(max(x, 0))), 4)
        )
    except Exception as e:
        log.error(f"Error calculating weight: {e}")

    try:
        # Overwrite CSV supaya insert_db otomatis ikut insert kolom weight
        df.to_csv(data_input_path, index=False)
        log.info(f"Overwrite output file with weight: {data_input_path}")
    except Exception as e:
        log.error(f"Error saved CSV output file: {e}")
        raise e
    
    # Upload the result data to MinIO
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
    
    log.info("Task completed successfully.")


# Function to insert CSV into database
def insert_db(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")

    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    
    catalog = 'sentiment_analysis'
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

    # # Config MinIO S3 Hook
    # s3_hook = S3Hook(aws_conn_id=config[catalog]['s3hook']['connection_id'])  # connection id didefinisikan di Airflow Connections
    # bucket_name = config[catalog]['s3hook']['bucket_name']
    # log.info("MinIO client configured.")

    keyword = config[catalog]['input']['keyword']
    since = config[catalog]['input']['filter_date']['since']
    until = config[catalog]['input']['filter_date']['until']
    # filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['input']['file_type']}"
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    # data_input_key = f"{config[catalog]['s3hook']['directory']}/{filename_input}"
    
    table_name = config[catalog]['database']['table_name']

    # # Download the data.csv file from MinIO
    # try:
    #     # minio_client.fget_object(bucket_name, data_input_key, data_input_path)
    #     # s3_hook.download_file(bucket_name=bucket_name, key=data_input_key, filename=data_input_path)
    #     key_obj = s3_hook.get_key(key=data_input_key, bucket_name=bucket_name)
    #     if key_obj is None:
    #         raise FileNotFoundError(f"File '{data_input_key}' not found in bucket '{bucket_name}'")

    #     # Pastikan direktori tujuan ada
    #     Path(data_input_path).parent.mkdir(parents=True, exist_ok=True)

    #     # Simpan ke file lokal
    #     key_obj.download_file(str(data_input_path))
        
    #     log.info(f"Downloaded {filename_input} from MinIO: s3://{bucket_name}/{data_input_key}")
    # except Exception as e:
    #     log.error(f"Error downloading {filename_input} from MinIO: {e}")

    # Connect to PostgreSQL
    hook = PostgresHook(postgres_conn_id=config[catalog]['database']['connection_id']) 
    conn = hook.get_conn()
    cursor = conn.cursor()
    log.info("Connected to PostgreSQL database.")
    
    # Read file csv
    df = pd.read_csv(data_input_path)
    log.info(f'Load data labeled: {data_input_path}')

    # Insert data per row
    for _, row in df.iterrows():
        # Cek apakah uuid sudah ada
        cursor.execute(
            f"SELECT 1 FROM {table_name} WHERE uuid = %s LIMIT 1",
            (row["uuid"],)
        )
        exists = cursor.fetchone()

        if exists:
            log.info(f"UUID {row['uuid']} already exists.")
        
        query = f"""
            INSERT INTO {table_name} (
                uuid, file_id, conversation_id_str, created_at, favorite_count, full_text,
                id_str, image_url, in_reply_to_screen_name, lang, location,
                quote_count, reply_count, retweet_count, tweet_url,
                user_id_str, username, predicted_sentiment, probability, engagement_score, weight
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (uuid)
            DO UPDATE SET
                load_ts = CURRENT_TIMESTAMP,
                file_id = EXCLUDED.file_id,
                conversation_id_str = EXCLUDED.conversation_id_str,
                created_at = EXCLUDED.created_at,
                favorite_count = EXCLUDED.favorite_count,
                full_text = EXCLUDED.full_text,
                id_str = EXCLUDED.id_str,
                image_url = EXCLUDED.image_url,
                in_reply_to_screen_name = EXCLUDED.in_reply_to_screen_name,
                lang = EXCLUDED.lang,
                location = EXCLUDED.location,
                quote_count = EXCLUDED.quote_count,
                reply_count = EXCLUDED.reply_count,
                retweet_count = EXCLUDED.retweet_count,
                tweet_url = EXCLUDED.tweet_url,
                user_id_str = EXCLUDED.user_id_str,
                username = EXCLUDED.username,
                predicted_sentiment = EXCLUDED.predicted_sentiment,
                probability = EXCLUDED.probability,
                engagement_score = EXCLUDED.engagement_score,
                weight = EXCLUDED.weight
        """

        values = (
            row["uuid"],
            filename_input,
            row["conversation_id_str"],
            row["created_at"],
            row["favorite_count"],
            row["full_text"],
            row["id_str"],
            row["image_url"],
            row["in_reply_to_screen_name"],
            row["lang"],
            row["location"],
            row["quote_count"],
            row["reply_count"],
            row["retweet_count"],
            row["tweet_url"],
            row["user_id_str"],
            row["username"],
            row["predicted_sentiment"],
            row["probability"],
            row["engagement_score"],
            row["weight"]
        )
        
        try:
            cursor.execute(query, values)
            log.info("Data inserted into the database successfully.")
        except Exception as e:
            log.error(f"Failed insert data conversation_id: {row['conversation_id_str']}")
            log.error(f"Error inserting row into database: {e}")
            raise e
            
    conn.commit()
    cursor.close()
    conn.close()
    log.info("Task completed successfully.")
    
    # # Delete file csv after insert
    # try:
    #     if os.path.exists(data_input_path):
    #         os.remove(data_input_path)
    #         log.info(f"File {data_input_path} have deleted after insert.")
    #     else:
    #         log.warning(f"File {data_input_path} not found for deletion.")
    # except Exception as e:
    #     log.error(f"Error deleting file {data_input_path}: {e}")


# Function to send alerts
def send_alert(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")

    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    # CREDENTIAL_PATH = os.path.join(WORKING_DIR, 'config/credential.json')

    catalog = 'sentiment_analysis'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    # credential = load_credentials(log, CREDENTIAL_PATH)
    credential = load_credentials(
        log,
        s3_conn_id=config[catalog]["s3hook"]["connection_id"],
        bucket_name=config[catalog]["s3hook"]["bucket_name"],
        object_name=config[catalog]["s3hook"]["credentials_object"],
    )
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')

    # Load config of catalog
    keyword = config[catalog]['input']['keyword']
    since = config[catalog]['input']['filter_date']['since']
    until = config[catalog]['input']['filter_date']['until']
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    # data_input_key = f"{config[catalog]['s3hook']['directory']}/{filename_input}"
    
    # Get detail data from filename
    log.info(f"Get detail data.")
    parts = filename_input.split("_")
    week_start, week_end = parts[-3], parts[-2]
    week_start = f"{week_start[:4]}-{week_start[4:6]}-{week_start[6:]}"
    week_end = f"{week_end[:4]}-{week_end[4:6]}-{week_end[6:]}"
    
    # Build dynamic DAG task link
    log.info(f"Get link of task running.")
    ti = kwargs["ti"]
    base_url = f"{credential.get('AIRFLOW_API_HOST', 'http://localhost')}:{credential.get('AIRFLOW_API_PORT', '8080')}"
    dag_task_link = f"{base_url}/dags/{ti.dag_id}/grid?dag_run_id={ti.run_id}&task_id={ti.task_id}"
    
    # Load data labeled (temp) from task prev
    log.info(f"Load data labeled: {filename_input}")
    try:
        df = pd.read_csv(data_input_path)
        log.info(f"Load data successfully.")
    except Exception as e:
        log.error(f"Failed to load data from file: {data_input_path}")
        log.error(f"Error reading CSV file: {e}")
        raise e

    # Summarize sentiment
    try:
        summary = summarize_sentiment(log, df)
        log.info(f"Summarize sentiment completed.")
    except Exception as e:
        log.error(f"Failed to summarize sentiment for file: {data_input_path}")
        log.error(f"Error summarizing sentiment: {e}")
        raise e

    # Build message
    try:
        message = build_summary_message(log, summary, week_start, week_end, event_date, dag_task_link)
        log.info(f"Summary message created.")
    except Exception as e:
        log.error(f"Failed to build summary message for file: {data_input_path}")
        log.error(f"Error building summary message: {e}")
        raise e

    # Send email & telegram
    try:
        log.info("Sending email alert.")
        send_email(log, credential, message, dag_task_link)

        log.info("Sending telegram alert.")
        send_telegram(log, credential, message)
        
        log.info(f"Alerts sent successfully.")
    except Exception as e:
        log.error(f"Failed to send alerts for file: {data_input_path}")
        log.error(f"Error sending alerts: {e}")
        raise e

    log.info("Task completed successfully.")


# Function to delete temp file labeled
def housekeeping_file(**kwargs):
    # Ambil execution_date (UTC) lalu konversi ke WIB
    execution_date_utc = kwargs["data_interval_start"].in_timezone("UTC")
    event_date = execution_date_utc.in_timezone("Asia/Jakarta").strftime("%Y-%m-%d")

    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # WORKING_DIR = Path(__file__).resolve().parent.parent
    WORKING_DIR = os.path.join(os.path.dirname(__file__), "..")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')

    catalog = 'sentiment_analysis'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["airflow"])
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')

    # Load config of catalog
    keyword = config[catalog]['input']['keyword']
    since = config[catalog]['input']['filter_date']['since']
    until = config[catalog]['input']['filter_date']['until']
    filename_input = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_input_path = os.path.abspath(os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_input))
    
    # Delete file csv after insert
    log.info(f'Temporary data labeled: {data_input_path}')
    log.info(f"Deleting file {filename_input}")
    try:
        if os.path.exists(data_input_path):
            os.remove(data_input_path)
            log.info(f"File {filename_input} have deleted.")
        else:
            log.warning(f"File {filename_input} not found for deletion.")
    except Exception as e:
        log.error(f"Error deleting file {filename_input}: {e}")
        raise e
    
    log.info("Task completed successfully.")
        