import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
# Fungsi untuk insert CSV ke database
def load_csv_to_postgres():
    # Connect to PostgreSQL
    hook = PostgresHook(postgres_conn_id='postgres_tweets')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Read file csv
    base_dir = os.path.join(os.path.dirname(__file__), "..", "data")  # naik dari /airflow/script ke /airflow, lalu ke / (SentifyFlow)
    file_path = os.path.abspath(os.path.join(base_dir, "data_tweet_bbca_202504.csv"))
    print(f"Base directory: {base_dir}")
    print(f"File path: {file_path}")
    df = pd.read_csv(file_path)

    # Insert data per row
    for _, row in df.iterrows():
        query = f"""
            INSERT INTO tweets_raw (
                conversation_id_str, created_at, favorite_count, full_text,
                id_str, image_url, in_reply_to_screen_name, lang, location,
                quote_count, reply_count, retweet_count, tweet_url,
                user_id_str, username
            )
            VALUES (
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
        cursor.execute(query)

    conn.commit()
    cursor.close()
    conn.close()
