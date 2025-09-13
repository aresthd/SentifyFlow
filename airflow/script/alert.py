import os
import smtplib
import ssl
import pandas as pd
import requests
import textwrap
from pathlib import Path
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.application import MIMEApplication
from datetime import datetime
from dotenv import load_dotenv



# =========================
# Setup logging
# =========================
def setup_logging(log_file=None):
    """Setup logger with console + file handler."""
    handlers = [logging.StreamHandler()]
    if log_file:
        os.makedirs(os.path.dirname(log_file), exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=handlers,
    )
    return logging.getLogger(__name__)


log = setup_logging("logs/send_alert.log")




def task_send_alert(**kwargs):
    log.info("=== Starting task_send_alert ===")

    WORKING_DIR = Path(__file__).resolve().parent.parent
    FILE_LABELED = os.path.join(
        WORKING_DIR, "data", "data_tweet_bbca_20250825_20250831_labeled.csv"
    )
    CRED_PATH = os.path.join(WORKING_DIR, "credential.json")

    if not os.path.exists(FILE_LABELED):
        log.error(f"CSV not found: {FILE_LABELED}")
        raise FileNotFoundError(f"CSV tidak ditemukan: {FILE_LABELED}")

    log.info(f"Loading credentials from {CRED_PATH}")
    with open(CRED_PATH, "r") as f:
        credential = json.load(f)
    log.info("Credentials loaded successfully.")

    summary = summarize_sentiment(FILE_LABELED)

    out_dir = os.path.join(WORKING_DIR, "out")
    os.makedirs(out_dir, exist_ok=True)
    attach_path = os.path.join(out_dir, "sentiment_summary.csv")
    pd.DataFrame([summary]).drop(columns=["examples"]).to_csv(attach_path, index=False)
    log.info(f"Summary saved to {attach_path}")

    fname = Path(FILE_LABELED).stem
    parts = fname.split("_")
    week_start, week_end = parts[-3], parts[-2]
    week_start_fmt = f"{week_start[:4]}-{week_start[4:6]}-{week_start[6:]}"
    week_end_fmt = f"{week_end[:4]}-{week_end[4:6]}-{week_end[6:]}"

    event_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    dag_task_link = credential.get("DAG_TASK_LINK", "Not Provided")

    message = build_summary_message(summary, week_start_fmt, week_end_fmt, event_date, dag_task_link)

    log.info("Sending email alert.")
    send_email(credential, message, dag_task_link, attach_path)

    log.info("Sending telegram alert.")
    send_telegram(credential, message, dag_task_link)

    log.info("=== task_send_alert completed ===")