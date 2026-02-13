import os
from pathlib import Path
from minio import Minio
from minio.error import S3Error

from helpers import (
	load_catalog,
	setup_logging,
	enrich_usernames_in_csv
)


if __name__ == '__main__':
	# WORKING_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
	WORKING_DIR = Path(__file__).resolve().parent.parent
	CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
	event_date = os.environ.get('EVENT_DATE', 'current')
	catalog = 'find_username'
	config = load_catalog(CATALOG_FILE, start_date=event_date)
	log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["filename"])
	log.info(f"Project path: {WORKING_DIR}")
	log.info(f'Event date: {event_date}')
	log.info(f'Load catalog {catalog}: {config[catalog]}')

	# Configure the MinIO client with your MinIO server details
	try:
		minio_client = Minio(
			os.environ.get('MINIO_ENDPOINT'),  # Replace with your MinIO server address and port
			access_key=os.environ.get('MINIO_ACCESS_KEY_ID'),
			secret_key=os.environ.get('MINIO_SECRET_ACCESS_KEY'),
			secure=False,  # Set to True if using HTTPS
		)
		# Define the bucket name
		bucket_name = os.environ.get('MINIO_BUCKET_NAME')
		log.info("MinIO client configured.")
	except Exception as e:
		log.error(f"Error configuring MinIO client: {e}")

	log.info("Starting the finding process.")
	keyword = config[catalog]['search']['keyword']
	limit = config[catalog]['search']['limit']
	language = config[catalog]['search']['language']
	since = config[catalog]['filter_date']['since']
	until = config[catalog]['filter_date']['until']

	filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['input']['suffix']}{config[catalog]['input']['file_type']}"
	data_input_path = os.path.join(WORKING_DIR, config[catalog]['input']['directory'], filename_input)
	data_input_key = f"{config[catalog]['input']['directory']}/{filename_input}"

	filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
	data_output_path = os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_output)
	data_output_key = f"{config[catalog]['output']['directory']}/{filename_output}"

	# Download data from MinIO
	try:
		minio_client.fget_object(bucket_name, data_input_key, data_input_path)
		log.info(f"Downloaded {filename_input} from MinIO: s3://{bucket_name}/{data_input_key}")
	except Exception as e:
		log.error(f"Error downloading {filename_input} from MinIO: {e}")

	# Find usernames in the CSV file
	df_result = enrich_usernames_in_csv(log, data_input_path, data_output_path, 15)

	# Upload the result back to MinIO
	if df_result is not None:
		try:
			minio_client.fput_object(bucket_name, data_output_key, data_output_path)
			log.info(f"Uploaded {filename_output} to MinIO: s3://{bucket_name}/{data_output_key}")
		except S3Error as e:
			log.error(f"Error uploading {filename_output} to MinIO: {e}")
	else:
		log.error("Username enrichment failed; no data to upload.")
	
	log.info("Finding process completed.")

