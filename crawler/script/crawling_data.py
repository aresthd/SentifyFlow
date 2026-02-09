import os
from pathlib import Path
from minio import Minio
from minio.error import S3Error

from helpers import (
    load_catalog,
    setup_logging,
    load_credentials,
    crawl_twitter
)


if __name__ == '__main__':    
    # WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    WORKING_DIR = Path(__file__).resolve().parent.parent
    CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
    event_date = os.environ.get('EVENT_DATE', 'current')
    catalog = 'crawling_data'
    config = load_catalog(CATALOG_FILE, start_date=event_date)
    log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["filename"])
    log.info(f"Project path: {WORKING_DIR}")
    log.info(f'Event date: {event_date}')
    log.info(f'Load catalog {catalog}: {config[catalog]}')

    # Configure the MinIO client with your MinIO server details
    minio_client = Minio(
        os.environ.get('MINIO_ENDPOINT'),  # Replace with your MinIO server address and port
        access_key=os.environ.get('MINIO_ACCESS_KEY_ID'),
        secret_key=os.environ.get('MINIO_SECRET_ACCESS_KEY'),
        secure=False,  # Set to True if using HTTPS
    )
    # Define the bucket name
    bucket_name = os.environ.get('MINIO_BUCKET_NAME')
    log.info("MinIO client configured.")
    
    log.info("Starting the crawling process.")
    keyword = config[catalog]['search']['keyword']
    limit = config[catalog]['search']['limit']
    language = config[catalog]['search']['language']
    since = config[catalog]['filter_date']['since']
    until = config[catalog]['filter_date']['until']
    # filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['output']['file_type']}"
    filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
    data_output_path = os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_output)
    data_output_key = f"{config[catalog]['s3hook']['directory']}/{filename_output}"
    # SEARCH = f'{KEYWORD} since:2025-02-01 until:2025-02-28 lang:id'
    search = f'{keyword} since:{since} until:{until} lang:{language}'
    log.info(f'Search: {search}')
    log.info(f'Path file output: {data_output_path}')
    
    # Load credentials from .env file
    credentials = load_credentials(log, minio_client, bucket_name, 'auth/credential.json')
    if credentials['TWITTER_AUTH_TOKEN']:
        log.info("Credentials loaded successfully.")
        log.info(f"Crawling tweets with keyword: {keyword}")
        result = crawl_twitter(log, WORKING_DIR, data_output_path, filename_output, search, limit, credentials['TWITTER_AUTH_TOKEN'])
        if result == 'success':
            log.info(f"Data has been saved to {data_output_path}")
            # Upload the trained model to MinIO
            try:
                minio_client.fput_object(bucket_name, data_output_key, data_output_path)
                log.info(f"Data {filename_output} uploaded to MinIO: s3://{bucket_name}/{data_output_key}")
            except S3Error as e:
                log.error(f"Error uploading data {filename_output} to MinIO: {e}")
        else:
            log.error("Failed to crawl tweets.")
    else:
        log.error("Cannot start crawling without AUTH_TOKEN.")
