import os
import smtplib
import ssl
import pandas as pd
import requests
import textwrap
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.application import MIMEApplication
from datetime import datetime

# ==============
# CONFIG
# ==============
CSV_PATH = os.getenv("SENTIFYFLOW_SENTIMENT_CSV", "sentiment_latest.csv")

# Email config
SMTP_SERVER = os.getenv("SMTP_SERVER", "smtp.gmail.com")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
EMAIL_SENDER = os.getenv("EMAIL_SENDER", "your_email@gmail.com")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD", "your_password_or_app_password")
EMAIL_RECEIVER = os.getenv("EMAIL_RECEIVER", "target_email@gmail.com")

# Telegram config
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def format_pct(x):
    return f"{x*100:.2f}%" if x else "0%"


def summarize_sentiment(csv_path):
    df = pd.read_csv(csv_path)
    total = len(df)

    # Asumsi kolom "sentiment"
    pos = (df["sentiment"].str.lower() == "positive").sum()
    neg = (df["sentiment"].str.lower() == "negative").sum()
    neu = (df["sentiment"].str.lower() == "neutral").sum()

    pos_rate = pos / total if total else 0
    neg_rate = neg / total if total else 0
    neu_rate = neu / total if total else 0

    return {
        "total": total,
        "positive": pos,
        "neutral": neu,
        "negative": neg,
        "pos_rate": pos_rate,
        "neu_rate": neu_rate,
        "neg_rate": neg_rate,
    }


def send_email(summary, attach_path=None):
    subject = f"[SentifyFlow] Ringkasan Sentiment - {datetime.now().strftime('%Y-%m-%d')}"
    body_html = f"""
    <h2>Ringkasan Sentiment</h2>
    <table border="1" cellpadding="6" cellspacing="0">
      <tr><td>Total</td><td>{summary['total']}</td></tr>
      <tr><td>Positive</td><td>{summary['positive']} ({format_pct(summary['pos_rate'])})</td></tr>
      <tr><td>Neutral</td><td>{summary['neutral']} ({format_pct(summary['neu_rate'])})</td></tr>
      <tr><td>Negative</td><td>{summary['negative']} ({format_pct(summary['neg_rate'])})</td></tr>
    </table>
    """

    msg = MIMEMultipart()
    msg["From"] = EMAIL_SENDER
    msg["To"] = EMAIL_RECEIVER
    msg["Subject"] = subject
    msg.attach(MIMEText(body_html, "html"))

    # Lampirkan file CSV jika ada
    if attach_path and os.path.exists(attach_path):
        with open(attach_path, "rb") as f:
            part = MIMEApplication(f.read(), Name=os.path.basename(attach_path))
        part["Content-Disposition"] = f'attachment; filename="{os.path.basename(attach_path)}"'
        msg.attach(part)

    context = ssl.create_default_context()
    with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
        server.starttls(context=context)
        server.login(EMAIL_SENDER, EMAIL_PASSWORD)
        server.sendmail(EMAIL_SENDER, EMAIL_RECEIVER, msg.as_string())
    print("✅ Email terkirim!")


def send_telegram(summary):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("⚠️ Telegram token/chat_id belum diset, skip...")
        return

    text = textwrap.dedent(f"""
    📊 *SentifyFlow - Ringkasan Sentiment*
    Total: {summary['total']}
    Positive: {summary['positive']} ({format_pct(summary['pos_rate'])})
    Neutral: {summary['neutral']} ({format_pct(summary['neu_rate'])})
    Negative: {summary['negative']} ({format_pct(summary['neg_rate'])})
    """)

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    resp = requests.post(url, json={
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "Markdown"
    })

    if resp.ok:
        print("✅ Telegram terkirim!")
    else:
        print("❌ Gagal kirim Telegram:", resp.text)


if __name__ == "__main__":
    if not os.path.exists(CSV_PATH):
        raise FileNotFoundError(f"CSV tidak ditemukan: {CSV_PATH}")

    summary = summarize_sentiment(CSV_PATH)

    # Simpan ringkasan ke file CSV untuk lampiran
    attach_path = "sentiment_summary.csv"
    pd.DataFrame([summary]).to_csv(attach_path, index=False)

    send_email(summary, attach_path)
    send_telegram(summary)
