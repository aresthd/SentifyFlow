import os
# import time
import yaml
import re
import pytz
# import shutil
import logging
import json
import pandas as pd
# import subprocess
# from pathlib import Path
from dateutil.parser import parse
# from dotenv import set_key, load_dotenv
# from cryptography.fernet import Fernet
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

import textwrap
import requests

import ssl
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.application import MIMEApplication

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# from selenium import webdriver
# from selenium.webdriver.common.by import By
# from selenium.webdriver.common.keys import Keys
# from selenium.webdriver.chrome.options import Options
# from selenium.webdriver.chrome.service import Service
# from webdriver_manager.chrome import ChromeDriverManager
# from selenium.webdriver.support.ui import WebDriverWait
# from selenium.webdriver.support import expected_conditions as EC
# from selenium.common.exceptions import TimeoutException


# cache global (1x per parse process)
_CREDENTIALS_CACHE = None

# ================================
# Common Functions
# ================================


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


# Check existence of file
def check_exist_file(file_path):
	"""Check if the file exists."""
	if not os.path.exists(file_path):
		return False, f"Configuration file not found: {file_path}"
	else:
		return True, f"File {file_path} exists."


# Load credentials from MinIO using S3Hook
def load_credentials(log, s3_conn_id, bucket_name, object_name):
	"""
	Load credentials JSON from MinIO using Airflow Connection (S3Hook).

	Behavior:
	- Cached: only fetch once per scheduler/webserver parse process
	- Safe for DAG parsing:
		If MinIO down while parsing -> return {} (DAG still loads)
	- Runtime safety:
		Tasks that need credentials will fail because keys missing
	"""

	global _CREDENTIALS_CACHE

	# =========================
	# 1) Return from cache
	# =========================
	if _CREDENTIALS_CACHE is not None:
		log.info("Credentials loaded from cache (no MinIO call).")
		return _CREDENTIALS_CACHE

	# =========================
	# 2) Fetch from MinIO
	# =========================
	log.info(f"Fetching credentials from MinIO: s3://{bucket_name}/{object_name}")
	try:
		s3_hook = S3Hook(aws_conn_id=s3_conn_id)

		key_obj = s3_hook.get_key(key=object_name, bucket_name=bucket_name)
		if key_obj is None:
			raise FileNotFoundError(
				f"Credentials JSON not found: s3://{bucket_name}/{object_name}"
			)

		data = key_obj.get()["Body"].read()
		credentials = json.loads(data.decode("utf-8"))

		# save cache
		_CREDENTIALS_CACHE = credentials

		log.info("Credentials loaded successfully from MinIO and cached.")
		return credentials

	except Exception as e:
		# IMPORTANT:
		# Return empty dict so DAG parsing won't fail
		log.warning(
			f"MinIO unreachable / failed while parsing DAG. "
			f"DAG will still load, but tasks may fail at runtime. Error: {e}"
		)

		_CREDENTIALS_CACHE = {}  # cache empty so parsing doesn't keep retrying
		return _CREDENTIALS_CACHE


# Validate credentials keys
def validate_credentials(credentials: dict, required_keys: list):
	missing = [k for k in required_keys if not credentials.get(k)]
	if missing:
		raise ValueError(f"Missing credentials keys: {missing}")


# def load_credentials(log, credentials_path):
#     """Load all credentials from a JSON file into a dictionary."""
#     log.info("Loading credentials from JSON file.")
#     exist, msg = check_exist_file(credentials_path)
	
#     if exist:
#         log.info(msg)
#     else:
#         log.error(msg)
#         return None
	
#     try:
#         with open(credentials_path, "r") as f:
#             credentials = json.load(f)
#     except Exception as e:
#         log.error(f"Failed to load JSON file: {e}")
#         return None
	
#     log.info("Credentials loaded successfully.")    
#     return credentials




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
#     # load_dotenv(env_path)
	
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



# ================================
# Alert Functions
# ================================


def format_pct(x):
	return f"{x*100:.2f}%" if x else "0%"


def summarize_sentiment(log, df):
	log.info(f"Summarizing sentiment data.")
	# df = pd.read_csv(csv_path)
	total = len(df)
	log.info(f"Total records loaded: {total}")

	# ================================
	# Sentiment Summary
	# ================================
	pos = (df["predicted_sentiment"].str.lower() == "positive").sum()
	neg = (df["predicted_sentiment"].str.lower() == "negative").sum()
	neu = (df["predicted_sentiment"].str.lower() == "neutral").sum()

	pos_rate = pos / total if total else 0
	neg_rate = neg / total if total else 0
	neu_rate = neu / total if total else 0

	log.info(f"Sentiment counts → Positive: {pos}, Neutral: {neu}, Negative: {neg}")

	examples = {}
	for label in ["positive", "neutral", "negative"]:
		sample = (
			df[df["predicted_sentiment"].str.lower() == label]
			.head(3)["full_text"]
			.astype(str)
			.tolist()
		)
		examples[label] = sample


	# ================================
	# Weighting Metrics Summary
	# ================================
	df["weight"] = pd.to_numeric(df.get("weight", 0), errors="coerce").fillna(0)
	df["probability"] = pd.to_numeric(df.get("probability", 0), errors="coerce").fillna(0)

	# Sentiment score mapping
	sentiment_map = {"positive": 1, "neutral": 0, "negative": -1}
	df["sentiment_score"] = df["predicted_sentiment"].map(sentiment_map).fillna(0)

	total_weight = df["weight"].sum()

	# Weighted Sentiment Score (-1..+1)
	if total_weight > 0:
		weighted_sentiment_score = (df["sentiment_score"] * df["weight"]).sum() / total_weight
	else:
		weighted_sentiment_score = 0

	# Net Sentiment Score (-1..+1)
	net_sentiment_score = ((pos - neg) / total) if total else 0

	# Market Sentiment Index (0..100)
	market_sentiment_index = (weighted_sentiment_score + 1) * 50

	# Bullish vs Bearish Pressure (0..1)
	pos_weight = df.loc[df["predicted_sentiment"] == "positive", "weight"].sum()
	neg_weight = df.loc[df["predicted_sentiment"] == "negative", "weight"].sum()

	pressure_denom = pos_weight + neg_weight
	bullish_pressure = (pos_weight / pressure_denom) if pressure_denom > 0 else 0.5
	bearish_pressure = (neg_weight / pressure_denom) if pressure_denom > 0 else 0.5

	# Confidence (average probability)
	avg_confidence = df["probability"].mean() if total else 0

	# Top movers (top 3 by weight)
	top_movers = (
		df.sort_values("weight", ascending=False)
		.head(3)[["username", "predicted_sentiment", "weight", "tweet_url", "full_text"]]
		.fillna("")
		.to_dict(orient="records")
	)

	return {
		"total": total,
		"positive": pos,
		"neutral": neu,
		"negative": neg,
		"pos_rate": pos_rate,
		"neu_rate": neu_rate,
		"neg_rate": neg_rate,
		"net_sentiment_score": net_sentiment_score,
		"weighted_sentiment_score": weighted_sentiment_score,
		"market_sentiment_index": market_sentiment_index,
		"bullish_pressure": bullish_pressure,
		"bearish_pressure": bearish_pressure,
		"avg_confidence": avg_confidence,
		"top_movers": top_movers,
	}


def export_summary(log, out_dir, summary, week_start, week_end):
	os.makedirs(out_dir, exist_ok=True)
	filename = f"sentiment_summary_{week_start}_{week_end}.csv"
	data_out_path = os.path.join(out_dir, filename)
	pd.DataFrame([summary]).drop(columns=["examples"]).to_csv(data_out_path, index=False)
	log.info(f"Summary saved to: {data_out_path}")
	return data_out_path


def build_summary_message(log, summary, week_start, week_end, event_date, link_task):
	log.info("Building professional summary message.")

	msi = summary["market_sentiment_index"]

	# label index
	if msi >= 70:
		market_label = "🟢 Bullish"
	elif msi >= 55:
		market_label = "🟡 Slight Bullish"
	elif msi >= 45:
		market_label = "⚪ Neutral"
	elif msi >= 30:
		market_label = "🟠 Slight Bearish"
	else:
		market_label = "🔴 Bearish"

	movers_text = ""
	for i, t in enumerate(summary.get("top_movers", []), start=1):
		movers_text += (
			f"\n{i}. @{t['username']} | {t['predicted_sentiment']} | weight: {t['weight']:.4f}\n"
			f"   {t['tweet_url']}"
		)

	# Final message
	message = textwrap.dedent(f"""
	📊 *SentifyFlow Market Sentiment Alert* ({event_date})
	Period: {week_start} — {week_end}

	💡 Market Signal:
	Index: *{summary['market_sentiment_index']:.2f}/100* → {market_label}
	Weighted Score: {summary['weighted_sentiment_score']:+.4f}
	Net Score: {summary['net_sentiment_score']:+.4f}

	📌 Sentiment Summary:
	Positive: {summary['positive']} ({format_pct(summary['pos_rate'])})
	Neutral: {summary['neutral']} ({format_pct(summary['neu_rate'])})
	Negative: {summary['negative']} ({format_pct(summary['neg_rate'])})

	⚖️ Pressure:
	Bullish Pressure: {summary['bullish_pressure']*100:.2f}%
	Bearish Pressure: {summary['bearish_pressure']*100:.2f}%

	🎯 Model Confidence:
	Avg Probability: {summary['avg_confidence']*100:.2f}%

	🚀 Top Market Movers (highest weight):{movers_text}

	🔗 Link Task:
	{link_task}
	""").strip()

	return message
	

# def build_summary_message(log, summary, week_start, week_end, event_date, link_task):
#     log.info("Building summary message.")
#     return textwrap.dedent(f"""
#     📊 *SentifyFlow Summary {event_date}* 
#     Date: {week_start} — {week_end}
#     Total Data: {summary['total']}
#     Positive: {summary['positive']} ({format_pct(summary['pos_rate'])})
#     Neutral: {summary['neutral']} ({format_pct(summary['neu_rate'])})
#     Negative: {summary['negative']} ({format_pct(summary['neg_rate'])})
#     Link Task : {link_task}
#     """)




def send_email(log, credential, message, link_task, attach_path=None):
	subject = f"[SentifyFlow] Sentiment Summary - {datetime.now().strftime('%Y-%m-%d')}"
	log.info(f"Preparing email with subject: {subject}")

	body_html = f"""
	<h2>SentifyFlow Summary</h2>
	<pre>{message}</pre>
	<p>🔗 <a href="{link_task}">Open DAG Task</a></p>
	"""

	msg = MIMEMultipart()
	msg["From"] = credential["SMTP_MAIL_FROM"]
	msg["To"] = credential["SMTP_MAIL_TO"]
	msg["Subject"] = subject
	msg.attach(MIMEText(body_html, "html"))

	if attach_path and os.path.exists(attach_path):
		log.info(f"Attaching file: {attach_path}")
		with open(attach_path, "rb") as f:
			part = MIMEApplication(f.read(), Name=os.path.basename(attach_path))
		part["Content-Disposition"] = f'attachment; filename="{os.path.basename(attach_path)}"'
		msg.attach(part)

	try:
		context = ssl.create_default_context()
		with smtplib.SMTP(credential["SMTP_HOST"], int(credential["SMTP_PORT"])) as server:
			log.info(f"Connecting to SMTP server {credential['SMTP_HOST']}:{credential['SMTP_PORT']}")
			server.starttls(context=context)
			server.login(credential["SMTP_MAIL_FROM"], credential["SMTP_PASSWORD"])
			log.info(f"Sending message to email: {credential['SMTP_MAIL_TO']}")
			server.sendmail(credential["SMTP_MAIL_FROM"], credential["SMTP_MAIL_TO"], msg.as_string())
		log.info("Email sent successfully.")
	except Exception as e:
		log.error(f"Failed to send email: {e}")
		raise e


def send_telegram(log, credential, message):
	if not credential.get("TELEGRAM_BOT_TOKEN") or not credential.get("TELEGRAM_CHAT_ID"):
		log.warning("⚠️ Telegram token/chat_id not set, skipping Telegram send.")
		return

	url = f"https://api.telegram.org/bot{credential['TELEGRAM_BOT_TOKEN']}/sendMessage"

	data = {
		"chat_id": credential["TELEGRAM_CHAT_ID"],
		"text": message,
		"parse_mode": "Markdown",
		"message_thread_id": int(credential["TELEGRAM_TOPIC_ID"]) if credential.get("TELEGRAM_TOPIC_ID") else None
	}
	data = {k: v for k, v in data.items() if v is not None}

	try:
		log.info("Sending message to Telegram.")
		resp = requests.post(url, json=data)
		if resp.ok:
			log.info("Telegram message sent successfully.")
		else:
			log.error(f"Failed to send Telegram message: {resp.text}")
	except Exception as e:
		log.error(f"Exception while sending Telegram: {e}")
		raise e
