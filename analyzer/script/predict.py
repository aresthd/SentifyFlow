import time
start_time = time.time()

import os
import psutil

# import yaml
# import re
# import pytz
# import logging
# import numpy as np
import pandas as pd
from pathlib import Path
# from dateutil.parser import parse
# from dotenv import set_key, load_dotenv
# from datetime import datetime, timedelta
# from dateutil.relativedelta import relativedelta
# import torch
# from model import SentimentClassifier
from minio import Minio
from minio.error import S3Error


# np.random.seed(seed=42)
# torch.manual_seed(42)
# device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

from helpers import (
	load_catalog,
 	setup_logging,
	set_seed,
	get_device,
  	load_model,
   	predict_sentiment
)


if __name__ == '__main__':
	# PROJECT_PATH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
	WORKING_DIR = Path(__file__).resolve().parent.parent
	CATALOG_FILE = os.path.join(WORKING_DIR, 'config/catalog.yml')
	event_date = os.environ.get('EVENT_DATE', 'current')
	catalog = 'sentiment_analysis'
	config = load_catalog(CATALOG_FILE, start_date=event_date)
	log = setup_logging(WORKING_DIR, config, catalog, config[catalog]["logging"]["filename"])
	log.info(f"Project path: {WORKING_DIR}")
	log.info(f'Event date: {event_date}')
	log.info(f'Load catalog {catalog}: {config[catalog]}')
 
	log.info("Starting the sentiment analysis.")
	pre_trained_model_name = config[catalog]['model']['pre_trained_model_name']
	max_len = config[catalog]['model']['max_length']
	model_path = config[catalog]['model']['model_path']
	seed = config[catalog]['model']['seed']
 
	class_names = config[catalog]['input']['class_names']
	keyword = config[catalog]['input']['keyword']
	since = config[catalog]['input']['filter_date']['since']
	until = config[catalog]['input']['filter_date']['until']
 	
	# filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}{config[catalog]['input']['file_type']}"
	filename_input = f"{config[catalog]['input']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['input']['suffix']}{config[catalog]['input']['file_type']}"
	data_input_path = os.path.join(WORKING_DIR, config[catalog]['input']['directory'], filename_input)
	data_input_key = f"{config[catalog]['input']['directory']}/{filename_input}"
 
	filename_output = f"{config[catalog]['output']['prefix']}_{keyword.lower()}_{since.replace('-', '')}_{until.replace('-', '')}_{config[catalog]['output']['suffix']}{config[catalog]['output']['file_type']}"
	data_output_path = os.path.join(WORKING_DIR, config[catalog]['output']['directory'], filename_output)
	data_output_key = f"{config[catalog]['s3hook']['directory']}/{filename_output}"


	# log.info(f"pre_trained_model_name: {pre_trained_model_name}")
	# log.info(f"max_len: {max_len}")
	# log.info(f"model_path: {model_path}")
	# log.info(f"class_names: {class_names}")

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

	# Download data from MinIO
	try:
		minio_client.fget_object(bucket_name, data_input_key, data_input_path)
		# s3_hook.download_file(bucket_name=bucket_name, key=data_key, filename=data_path)
		# key_obj = s3_hook.get_key(key=data_key, bucket_name=bucket_name)
		# if key_obj is None:
		# 	raise FileNotFoundError(f"File '{data_key}' not found in bucket '{bucket_name}'")

		# # Pastikan direktori tujuan ada
		# Path(data_input_path).parent.mkdir(parents=True, exist_ok=True)

		# # Simpan ke file lokal
		# key_obj.download_file(str(data_input_path))
		
		log.info(f"Downloaded {filename_input} from MinIO: s3://{bucket_name}/{data_input_key}")
	except Exception as e:
		log.error(f"Error downloading {filename_input} from MinIO: {e}")


	# Set seed & get device
	set_seed(seed)
	device = get_device()
	log.info(f"Set seed: {seed}")
	log.info(f"Using device: {device}")

	# Load the model
	tokenizer, model = load_model(log, pre_trained_model_name, model_path, device)
	if tokenizer is None or model is None:
		log.error("Model loading failed.")
		exit()
  
	# Load the data
	log.info(f"Data input path: {data_input_path}")
	df_predict = pd.read_csv(data_input_path)
	tweet_text = df_predict['full_text'].to_list()

	# Predict sentiment
	# tweet_text = 'tidak usah beli saham bbca'
	# tweet_text = ['tidak usah beli saham bbca', 'ayo beli saham bbca']
	res_sentiment = []
	res_prob = []
	if isinstance(tweet_text, list):
		for i, text in enumerate(tweet_text, start=1):
			log.info(f"Processing tweet for index {i}")
			prob, sentiment = predict_sentiment(text, tokenizer, model, max_len, class_names, device)
			res_sentiment.append(sentiment)
			res_prob.append(round(prob, 4))
			log.info(f"Tweet text: {text}")
			log.info(f"Predicted sentiment: {sentiment}")
			log.info(f"Probabilities: {prob}")
			log.info(f"-----------------")

		# Save results
		df_predict['predicted_sentiment'] = res_sentiment
		df_predict['probability'] = res_prob
		df_predict.to_csv(data_output_path, index=False)
		log.info(f"Results saved to: {data_output_path}")
	else:
		prob, sentiment = predict_sentiment(tweet_text, tokenizer, model, max_len, class_names, device)
		log.info(f"Tweet text: {tweet_text}")
		log.info(f"Predicted sentiment: {sentiment}")
		log.info(f"Probabilities: {prob}")


	# Upload the results to MinIO
	try:
		minio_client.fput_object(bucket_name, data_output_key, data_output_path)
		log.info(f"File result {filename_output} uploaded to MinIO: s3://{bucket_name}/{data_output_key}")
	except S3Error as e:
		log.error(f"Error uploading {filename_output} results to MinIO: {e}")
	
 
	# Performance program
	end_time = time.time()
	process = psutil.Process(os.getpid())
	cpu_percent = psutil.cpu_percent(interval=1)
	memory_info = process.memory_info()

	log.info(f"Execution time: {end_time - start_time:.4f} seconds")
	log.info(f"CPU Usage: {cpu_percent}%")
	log.info(f"Memory Usage: {memory_info.rss / (1024 * 1024):.2f} MB")

