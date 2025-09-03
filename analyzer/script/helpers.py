# import time
# start_time = time.time()

import os
import yaml
import re
import pytz
import logging
import numpy as np
from dateutil.parser import parse
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import torch
from model import SentimentClassifier


# np.random.seed(seed=42)
# torch.manual_seed(42)
# device = torch.device("cuda" if torch.cuda.is_available() else "cpu")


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


# Set up seed
def set_seed(seed=42):
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)

# Get device
def get_device():
    return torch.device("cuda" if torch.cuda.is_available() else "cpu")


# Load model & tokenizer
def load_model(log, pre_trained_model_name, model_path, device):
	"""
	Load the tokenizer & model.
	"""
	log.info(f"Checking the availability of model files.")
	if not os.path.exists(model_path):
		log.error(f"Model file {model_path} does not exist.")
		return None, None
	
	# if not model_path.endswith('.pth'):
	# 	log.error(f"Model file {model_path} is not a .pth file.")
	# 	return None, None
	
	log.info(f"Model file available.")
	try:
		# tokenizer = transformers.BertTokenizer.from_pretrained(pre_trained_model_name)
		# model = torch.load(model_path, map_location=device, weights_only=False)
		log.info(f"Load model pretrained.")
		model = SentimentClassifier.from_pretrained(model_path)
		# model = SentimentClassifier(n_classes=3, pre_trained_model_name=pre_trained_model_name)
		# model = torch.load(model_path, map_location=device, weights_only=False)
		# model.load_state_dict(torch.load(model_path, map_location=device))
		log.info(f"Load tokenizer.")
		# tokenizer = model.load_tokenizer(pre_trained_model_name)
		# load model + tokenizer
		tokenizer = SentimentClassifier.load_tokenizer(model_path)
		model = model.to(device)
		model.eval()
		log.info(f"Model loaded successfully.")
		log.info(f"Load model from: {model_path}")
		return tokenizer, model
	except Exception as e:
		log.error(f"Failed to load model: {e}")
		return None, None


def predict_sentiment(tweet_text, tokenizer, model, max_len, class_names, device):
	"""
	Predict the sentiment of a tweet.
	"""
	encoded_review = tokenizer.encode_plus(
		tweet_text,
		max_length=max_len,
		add_special_tokens=True,
		return_token_type_ids=False,
		# pad_to_max_length=True,   
		padding='max_length',  # Ensure same length
		return_attention_mask=True,
		return_tensors='pt'
	)

	input_ids = encoded_review['input_ids'].to(device)
	attention_mask = encoded_review['attention_mask'].to(device)
	output = model(input_ids=input_ids, attention_mask=attention_mask)
	prob, prediction = torch.max(output, dim=1)
	
	return prob.item(), class_names[prediction.item()]
