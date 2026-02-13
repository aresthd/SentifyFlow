import os
import time
import yaml
import re
import pytz
import shutil
import logging
import subprocess
import json
import random
import pandas as pd
from pathlib import Path
from dateutil.parser import parse
from dotenv import set_key, load_dotenv
from cryptography.fernet import Fernet
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
from urllib.parse import urlparse, parse_qs
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import TimeoutException


# Get start date
def get_starting_date(option='current'):
	"""
	function to return starting date using option keys
		Args:
			option: string, list of values ['current' | 'yesterday' | 'daybeforeyesterday' | or date in str YYYY-MM-DD]
		Return:
			Date based on option and Jakarta timezone
	"""
	tz = pytz.timezone("Asia/Jakarta")              # Set timezone ke Asia/Jakarta
	current = datetime.now(tz=tz)                   # Ambil waktu saat ini sesuai timezone Jakarta
	
	if option == "current":                         # Jika opsi 'current', return waktu sekarang
		return current
	elif option == "yesterday":                     # Jika opsi 'yesterday', return waktu sekarang - 1 hari
		return current - timedelta(days=1)
	elif option == "daybeforeyesterday":            # Jika opsi 'daybeforeyesterday', return waktu sekarang - 2 hari
		return current - timedelta(days=2)
	elif option == "startofmonth":                  # Jika opsi 'startofmonth', return tanggal 1 di bulan berjalan
		return current.replace(day=1)
	else:
		try:
			return parse(option)                        # Coba parsing input (option) sebagai string tanggal
		except ValueError as e:                         # Jika gagal parsing, tampilkan pesan error
			raise ValueError(e, "option value only accept: 'current' | 'yesterday' | 'daybeforeyesterday' | `startofmonth` | or date in str format YYYY-MM-DD")


# Parse filter date
def date_reformat(str_pattern, prefix = "{~~~", postfix = "~~~}", start_date = None):
	"""
	function to reformat date from catalog, format {~~~%Y-%m-%d:day=1:current~~~} change to readable string date
		Args:
			str_pattern: string pattern from catalog, support %t for last day of the month
		Return:
			string, readable string date
	"""
	# Hapus prefix dan postfix khusus agar hanya tersisa pattern di dalamnya
	str_pattern = str_pattern.replace(prefix, "").replace(postfix, "")
	
	# Pisahkan format tanggal dari interval (misalnya %Y-%m-%d vs day=1:current)
	splitted = re.split(":([year|month|day|hour|minute|second]+[=])", str_pattern)
	date_format = splitted[0]                       # Format tanggal (misalnya %Y-%m-%d)
	interval_pattern = "".join(splitted[1:])        # Pola interval (misalnya day=1:current)
	interval = interval_pattern.split(":")[0]       # Ambil interval utama (misalnya day=1)

	try:
		if start_date:                              # Jika parameter start_date diberikan, gunakan itu
			start = start_date
		else:
			start = interval_pattern.split(":")[1]  # Jika tidak, ambil nilai setelah interval (misalnya "current")
	except:
		start = "current"                           # Default ke "current" jika parsing gagal

	# Mapping key interval supaya sesuai dengan argumen relativedelta
	timedelta_key = {
		"hour": "hours",
		"day": "days",
		"month": "months",
		"year": "years",
		"minute": "minutes",
		"second": "seconds",
	}

	interval_args = {}

	# Loop untuk parsing interval, misalnya "day=1|month=2"
	for interval_part in interval.split("|"):
		interval_key, interval_val = interval_part.split("=")
		interval_key = timedelta_key.get(interval_key, interval_key)   # Ubah ke bentuk plural sesuai relativedelta
		interval_args.update({interval_key: int(interval_val)})        # Simpan hasilnya dalam dict

	current_dt = get_starting_date(start)                        # Ambil tanggal awal sesuai opsi start
	output_dt = current_dt - relativedelta(**interval_args)     # Kurangi tanggal sesuai interval yang diberikan

	# Jika pattern menggunakan "%t" → artinya last day of month
	if "%t" in date_format:
		date_format = date_format.replace("%t", "%d")   # Ubah placeholder %t menjadi %d
		output_dt = (output_dt + relativedelta(months=1)).replace(day=1) - timedelta(days=1)
		# Logic: maju 1 bulan → set tanggal 1 → mundur 1 hari → dapat last day bulan saat ini

	return output_dt.strftime(date_format)          # Format tanggal sesuai date_format


# Function untuk load YAML configuration
def load_config(config_path):
	if not os.path.exists(config_path):
		raise FileNotFoundError(f"Configuration file not found: {config_path}")
	with open(config_path, "r", encoding="utf-8") as f:
		return yaml.safe_load(f)


# Function untuk recursive replace pattern date di catalog
def replace_dates_in_dict(data, start_date=None):
	"""
	Rekursif loop dict/list/str, lalu ganti value yang mengandung {~~~...~~~} dengan date_reformat
	"""
	if isinstance(data, dict):
		return {k: replace_dates_in_dict(v, start_date=start_date) for k, v in data.items()}
	elif isinstance(data, list):
		return [replace_dates_in_dict(v, start_date=start_date) for v in data]
	elif isinstance(data, str):
		# Cek apakah string mengandung pola {~~~...~~~}
		if re.search(r"{~~~.+?~~~}", data):
			return date_reformat(data, start_date=start_date)   # Format tanggal
		return data
	else:
		return data


# Function utama untuk load catalog
def load_catalog(config_path, start_date=None):
	"""
	Load catalog YAML, lalu parse semua tanggal {~~~...~~~} menggunakan date_reformat
	"""
	config = load_config(config_path)      # Load file YAML
	formatted_config = replace_dates_in_dict(config, start_date)   # Replace semua pola tanggal
	return formatted_config


# Logging setup
def setup_logging(working_dir, config, catalog, log_file):
	log_dir = os.path.join(working_dir, config[catalog]["logging"]["directory"])
	os.makedirs(log_dir, exist_ok=True)
	# log_file = os.path.join(log_dir, config[catalog]["logging"]["filename"])

	logging.basicConfig(
		level=logging.INFO,
		format="%(asctime)s | %(levelname)s | %(message)s",
		datefmt="%Y-%m-%d %H:%M:%S",
		handlers=[
			logging.FileHandler(log_file, encoding="utf-8"),
			logging.StreamHandler()
		]
	)
	return logging.getLogger(__name__)




# Check existence of .env file
def check_env_file(env_path):
	"""Check if the .env file exists."""
	if not os.path.exists(env_path):
		return False, f"Configuration file not found: {env_path}"
	else:
		return True, f"File {env_path} exists."


# def load_credentials(log, env_path):
#     """Load all credentials from the .env file into a dictionary."""
#     log.info("Loading credentials from .env file.")
#     exist, msg = check_env_file(env_path)
	
#     if exist:
#         log.info(msg)
#     else:
#         log.error(msg)
#         return None
	
#     # load semua variabel dari file .env
#     load_dotenv(env_path)
	
#     # Ambil semua environment variables ke dictionary
#     credentials = dict(os.environ)

#     # Cari semua key TWITTER_*
#     twitter_keys = {k: v for k, v in credentials.items() if k.startswith("TWITTER_")}
#     if not twitter_keys:
#         log.error("No TWITTER_* credentials found in .env file.")
#     else:
#         # Validasi apakah ada TWITTER_* yang kosong
#         for k, v in twitter_keys.items():
#             if not v:
#                 log.error(f"{k} is not set or empty.")
	
#     return credentials

def load_credentials(log, minio_client, bucket_name, object_name):
	"""
	Load credentials JSON file from MinIO and return as dictionary.
	
	Parameters:
	- log: logger (Airflow task logger / custom logger)
	- minio_client: Minio client object
	- bucket_name: bucket where credentials JSON stored
	- object_name: file path inside bucket (e.g. "configs/credentials.json")
	"""
	log.info(f"Loading credentials JSON from MinIO: {bucket_name}/{object_name}")

	try:
		# Get object from MinIO
		response = minio_client.get_object(bucket_name, object_name)
		data = response.read()
		response.close()
		response.release_conn()

		# Convert bytes -> dict
		credentials = json.loads(data.decode("utf-8"))

		log.info("Credentials loaded successfully from MinIO.")
		return credentials

	except Exception as e:
		log.error(f"Failed to load credentials from MinIO: {e}")
		return None

# Decrypt password
def decrypt_password(log, encryption_key, encrypted_password):
	"""Decrypt the password using Fernet symmetric encryption."""
	try:
		log.info("Decrypting password.")
		fernet = Fernet(encryption_key.encode())
		decrypted_password = fernet.decrypt(encrypted_password.encode()).decode()
		log.info("Password decrypted successfully.")
		return decrypted_password
	except Exception as e:
		log.error(e)
		return None


# Get Auth Token
def get_auth_token(log, email, username, password):
	"""Get the authentication token from twitter."""
	
	log.info("Setting up Chrome browser.")
	options = Options()
	options.add_argument("--headless")  # Comment if you want to see the browser
	options.add_argument("--disable-blink-features=AutomationControlled")
	options.add_argument("--no-sandbox")
	options.add_argument("--disable-dev-shm-usage")

	service = Service(ChromeDriverManager().install())
	driver = webdriver.Chrome(service=service, options=options)
	driver.maximize_window()
	log.info("Browser setup complete.")
	
	log.info("Starting Twitter login process.")
	# Step 1: Open Twitter login
	log.info("Opening Twitter login page.")
	driver.get("https://x.com/login")
	time.sleep(5)

	# Step 2: Find and fill email/username
	log.info("Filling in email.")
	# email_input = driver.find_element(By.NAME, "text")
	# email_input.send_keys(email)
	# email_input.send_keys(Keys.ENTER)
	# time.sleep(3)
	try:
		email_input = WebDriverWait(driver, 15).until(
			EC.presence_of_element_located((By.NAME, "text"))
		)
		email_input.send_keys(email)
		email_input.send_keys(Keys.ENTER)
		time.sleep(3)
	except TimeoutException:
		log.error("Timeout: Email input field not found on login page.")
		driver.save_screenshot("error_email_input_not_found.png")
		driver.quit()
		log.error('Login failed. Wrong email!')
		return None
	
	
	# Step 3: If Twitter asks for username (sometimes)
	log.info("Checking for username input.")
	try:
		if driver.find_element(By.NAME, "text"):
			log.info("Filling in username.")
		username_input = driver.find_element(By.NAME, "text")
		username_input.send_keys(username)
		username_input.send_keys(Keys.ENTER)
		time.sleep(3)
	except Exception as e:
		log.error('Login failed. Wrong username!')
		log.error(e)

	# Step 4: Fill password
	log.info("Filling in password.")
	password_input = driver.find_element(By.NAME, "password")
	password_input.send_keys(password)
	password_input.send_keys(Keys.ENTER)
	time.sleep(5)

	# Check if login failed
	log.info("Checking for login errors.")
	try:
		# Tunggu sampai elemen flash muncul
		flash_element = WebDriverWait(driver, 5).until(
			EC.presence_of_element_located(
				(By.XPATH, "//div[@role='alert'] | //div[@aria-live='polite']")
			)
		)
		flash_message = flash_element.text.strip()
		if "forgot password?" in flash_message.lower():
			log.error(f"Login failed. Wrong password!")
			return None
		else:
			log.error(f"Unexpected flash message: {flash_message}")
	except TimeoutException:
		log.error("No flash message found within timeout, assuming login succeeded or flash didn't load.")
	except Exception as e:
		log.error('Login errors.')
		log.error(e)
	
	# # Debug all divs to see what's visible
	# log.info("Debugging visible divs.")
	# time.sleep(2)  # Wait for the page to load completely
	# divs = driver.find_elements(By.XPATH, "//div")
	# for d in divs:
	#     if d.is_displayed():
	#         log.info("VISIBLE DIV:", d.text)
	# driver.save_screenshot("debug_flash.png")
	# log.info("Debug screenshot saved as debug_flash.png")
	
	# Step 5: Get Cookies
	log.info("Retrieving cookies.")
	cookies = driver.get_cookies()
	auth_token = None
	for cookie in cookies:
		if cookie['name'] == 'auth_token':
			auth_token = cookie['value']
			break

	driver.quit()
	log.info("Login process completed.")
	return auth_token


# Save Auth Token
def save_auth_token(log, env_path, auth_token):
	"""Save the authentication token to the .env file."""
	exist, msg = check_env_file(env_path)
	if exist:
		log.info(msg)
		log.info('Cheking availablity of auth token.')
		if auth_token:
			log.info("Saving authentication token to .env file.")
			set_key(str(env_path), "TWITTER_AUTH_TOKEN", auth_token)
			log.info("Auth token retrieved successfully!")
		else:
			log.error("Failed to retrieve auth token!")
	else:
		log.error("Cannot save auth token, .env file does not exist!")


# Command to crawl Twitter data
def crawl_twitter(log, working_dir, file_path, filename, search_query, limit, auth_token, tab='LATEST'):
	log.info("Checking for npx command.")
	npx_path = shutil.which("npx")
	if npx_path is None:
		log.error("npx not found. Please make sure Node.js is installed and added to PATH.")
		return 'error'
	else:
		log.info(f"npx found at {npx_path}")
	
	command = [
		npx_path, "-y", "tweet-harvest@2.6.1",
		"-o", filename,
		"-s", search_query,
		"--tab", tab,
		"-l", str(limit),
		"--token", auth_token
	]
	
	# Temp file
	temp_dir = os.path.join(working_dir, 'tmp')
	os.makedirs(temp_dir, exist_ok=True)  # buat folder logs kalau belum ada
	temp_file = os.path.join(working_dir, 'tmp', 'tweets-data', filename)
	
	try:
		log.info("Running command to crawl tweets.")
		process = subprocess.Popen(
			command,
			cwd=os.path.join(temp_dir),
			stdout=subprocess.PIPE,
			stderr=subprocess.STDOUT,
			text=True
		)

		for line in process.stdout:
			log.info(line.strip())  # tulis setiap output ke log

		process.wait()
		log.info("Running command completed.")
		
		# Memindahkan file dari folder code/tweets-data ke lokasi tujuan
		log.info(f"Temporary file path: {temp_file}")
		if os.path.exists(file_path):
			os.remove(file_path)
		os.rename(temp_file, file_path)
		log.info(f"File {filename} moved to {file_path}")
		return 'success'
	
	except Exception as e:
		log.error("Failed to crawl tweets.")
		log.error(f"An unexpected error occurred: {e}", exc_info=True)
		return 'error'
	

# Get username from user_id
def get_username_from_user_id(log, user_id, driver, timeout=10):
	"""
	Get username from twitter user_id by opening:
	https://twitter.com/intent/user?user_id=<user_id>

	Returns:
		str | None
	"""
	log.info(f"Start processing user_id: {user_id}")
	url = f"https://twitter.com/intent/user?user_id={user_id}"
	try:
		driver.get(url)
		log.info(f"Previous URL: {url}")
		WebDriverWait(driver, timeout).until(
			lambda d: "twitter.com" in d.current_url and "user_id" not in d.current_url
		)
	except Exception:
		log.warning(f"Timeout wait for redirect to {user_id}")

	try:
		current_url = driver.current_url
		log.info(f"Next URL: {current_url}")

		# Case 1: redirect ke halaman 404
		parsed_url = urlparse(current_url)
		path_clean = parsed_url.path.rstrip("/")

		if path_clean == "/404" and parsed_url.netloc in ["x.com", "twitter.com"]:
			log.error(f"Redirect to {parsed_url.netloc}/404 for user_id: {user_id}, username: None")
			return None

		query_params = parse_qs(parsed_url.query)
		# Case 2: username ada di query param
		if "screen_name" in query_params and len(query_params["screen_name"]) > 0:
			username = query_params["screen_name"][0].strip()

			# Memastikan username bukan 404
			if username and username.lower() != "404":
				log.info(f"Username from query: {username}")
				return username

			log.error(f"screen_name invalid ({username}) for user_id: {user_id}, username: None")
			return None

		# Case 3: redirect ke profil langsung
		path_parts = parsed_url.path.strip("/").split("/")
		if len(path_parts) == 1 and path_parts[0]:
			username = path_parts[0].strip()

			# Memastikan username bukan 404
			if username.lower() == "404":
				log.error(f"Redirect path /404 for user_id: {user_id}, username: None")
				return None

			log.info(f"Username from redirect path: {username}")
			return username
	except Exception as e:
		log.error(f"Username not found for user_id: {user_id}. URL: {current_url}")
		log.error(f"Exception: {e}")
	finally:
		log.info(f"Finished processing username for user_id: {user_id}")
	return None
	

# Get multiple username from csv
def enrich_usernames_in_csv(log, input_csv, output_csv, delay_seconds=5):
	# Read CSV
	try:
		log.info("Read CSV...")
		df = pd.read_csv(input_csv)

		user_ids = df["user_id_str"].dropna().unique().tolist()
		log.info(f"Total unique user_id: {len(user_ids)}")
	except Exception as e:
		log.error(f"Error reading CSV file: {e}")
		return None

	# Setup browser
	try:
		log.info("Setup browser...")
		options = Options()
		options.add_argument("--headless=new")  # jalan tanpa GUI
		options.add_argument("--disable-blink-features=AutomationControlled")
		options.add_argument("--no-sandbox")
		options.add_argument("--disable-dev-shm-usage")

		service = Service(ChromeDriverManager().install())
		driver = webdriver.Chrome(service=service, options=options)
		log.info("Browser ready.")
	except Exception as e:
		log.error(f"Error setting up browser: {e}")
		return None

	# Find usernames
	try:
		user_map = {}
		for uid in user_ids:
			log.info(f"Find username for ID: {uid}")
			try:
				username = get_username_from_user_id(log, uid, driver)
				user_map[uid] = username
			except Exception as e:
				log.error(f"Failed to get username for {uid}: {e}")
				user_map[uid] = None

			time.sleep(delay_seconds + random.uniform(0.5, 2.0))
	except Exception as e:
		log.error(f"Error during username enrichment: {e}")
		return None
	finally:
		driver.quit()

	# Export file output
	try:
		log.info("Add column username to DataFrame...")
		df["username"] = df["user_id_str"].map(user_map)

		if input_csv == output_csv:
			log.info(f"File result will overwrite the original file: {output_csv}")
			# backup_csv = input_csv.replace(".csv", "_bkp.csv")
			# log.info(f"Backing up original file to {backup_csv}")
			# shutil.copyfile(input_csv, backup_csv)
			# log.info("Backup completed.")
		else:
			log.info(f"Save result to {output_csv}")
   
		df.to_csv(output_csv, index=False)
		# log.info(f"Save result to {output_csv}")
		# df.to_csv(output_csv, index=False)
		return df
	except Exception as e:
		log.error(f"Error export file output: {e}")
		return None
		