import json
import time
import pandas as pd
import boto3
import os
import sys
from datetime import datetime
from kafka import KafkaConsumer

# Import config from same folder
from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_TRANSACTIONS,
    BATCH_SIZE,
    AWS_REGION,
    AWS_BUCKET_RAW
)

# ── S3 Client ────────────────────────────────
s3 = boto3.client('s3', region_name=AWS_REGION)

def create_consumer():
    """
    Connect to Kafka with retry logic
    """
    retries = 10
    for i in range(retries):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC_TRANSACTIONS,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                group_id='financeflow-consumer-group-v2'
            )
            print("✅ Connected to Kafka successfully!")
            return consumer
        except Exception as e:
            print(f"⏳ Kafka not ready... attempt {i+1}/{retries}")
            time.sleep(10)
    raise Exception("❌ Could not connect to Kafka")

def transform_transactions(transactions):
    """
    Clean and transform batch of transactions using pandas

    What we do:
    → Convert timestamps to proper datetime
    → Add processed_at timestamp
    → Categorize transaction size
    → Separate suspicious transactions
    → Add risk score
    """
    df = pd.DataFrame(transactions)

    # Convert timestamp to datetime
    df['timestamp'] = pd.to_datetime(df['timestamp'])

    # Add processing timestamp
    df['processed_at'] = datetime.now().isoformat()

    # Add transaction size category
    df['size_category'] = df['amount'].apply(
        lambda x: 'Large' if x > 1000
        else ('Medium' if x > 100
        else 'Small')
    )

    # Add risk score (0-100)
    df['risk_score'] = df.apply(calculate_risk_score, axis=1)

    # Add year/month/day for S3 partitioning
    df['year'] = df['timestamp'].dt.year
    df['month'] = df['timestamp'].dt.month
    df['day'] = df['timestamp'].dt.day
    

    return df

def calculate_risk_score(row):
    """
    Calculate risk score for each transaction

    Higher score = more suspicious
    """
    score = 0

    # High amount = higher risk
    if row['amount'] > 5000:
        score += 40
    elif row['amount'] > 1000:
        score += 20

    # Suspicious country = higher risk
    if row['country'] in ['XX', 'YY']:
        score += 40

    # Already flagged as suspicious
    if row['is_suspicious']:
        score += 20

    return min(score, 100)  # max score is 100

def upload_to_s3(df, batch_number, is_suspicious=False):
    """
    Upload processed transactions to S3
    """
    try:
        # Remove duplicate columns
        df = df.loc[:, ~df.columns.duplicated()]

        # Remove partition columns — Glue adds these from S3 path
        cols_to_drop = ['year', 'month', 'day']
        df = df.drop(columns=[c for c in cols_to_drop if c in df.columns])

        # Get date for partitioning
        today = datetime.now()
        year = today.year
        month = str(today.month).zfill(2)
        day = str(today.day).zfill(2)

        # Choose folder based on suspicious flag
        folder = 'suspicious' if is_suspicious else 'transactions'

        # S3 key with partitioning
        s3_key = f"raw/{folder}/year={year}/month={month}/day={day}/batch_{batch_number}.json"

        # Convert to JSON
        json_data = df.to_json(orient='records', lines=True)

        # Upload to S3
        s3.put_object(
            Bucket=AWS_BUCKET_RAW,
            Key=s3_key,
            Body=json_data,
            ContentType='application/json'
        )

        print(f"✅ Uploaded to S3: s3://{AWS_BUCKET_RAW}/{s3_key}")
        return s3_key

    except Exception as e:
        print(f"❌ S3 upload failed: {e}")
        raise

def print_batch_summary(df, batch_number):
    """
    Print summary of processed batch
    """
    suspicious_count = df['is_suspicious'].sum()
    high_risk = len(df[df['risk_score'] >= 60])

    print(f"\n{'='*60}")
    print(f"BATCH {batch_number} SUMMARY")
    print(f"{'='*60}")
    print(f"Total Transactions:  {len(df)}")
    print(f"Total Amount:        €{df['amount'].sum():.2f}")
    print(f"Average Amount:      €{df['amount'].mean():.2f}")
    print(f"Suspicious:          {suspicious_count}")
    print(f"High Risk (60+):     {high_risk}")
    print(f"By Size:")
    print(df['size_category'].value_counts().to_string())
    print(f"By Country (top 5):")
    print(df['country'].value_counts().head(5).to_string())
    print(f"{'='*60}\n")

def run_consumer():
    """
    Main function — reads from Kafka and processes transactions
    """
    print("🚀 Starting FinanceFlow Transaction Consumer...")
    print(f"Connecting to Kafka at: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"📡 Reading from Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"📨 Topic: {KAFKA_TOPIC_TRANSACTIONS}")
    print(f"📦 Batch size: {BATCH_SIZE}")
    print("-" * 60)

    consumer = create_consumer()
    batch = []
    batch_number = 1

    try:
        for message in consumer:
            transaction = message.value
            batch.append(transaction)

            # Show each transaction
            status = "🚨 SUSPICIOUS" if transaction['is_suspicious'] else "✅ Valid"
            print(f"Received {status}: "
                  f"{transaction['customer_name']} | "
                  f"€{transaction['amount']} | "
                  f"{transaction['merchant']} | "
                  f"{transaction['country']}")

            # Process when batch is full
            if len(batch) >= BATCH_SIZE:
                print(f"\n⚙️ Processing batch {batch_number}...")

                # Transform with pandas
                df = transform_transactions(batch)

                # Print summary
                print_batch_summary(df, batch_number)

                # Separate suspicious transactions
                df_normal = df[df['risk_score'] < 60]
                df_suspicious = df[df['risk_score'] >= 60]

                # Upload normal transactions
                if len(df_normal) > 0:
                    upload_to_s3(df_normal, batch_number, is_suspicious=False)

                # Upload suspicious transactions separately
                if len(df_suspicious) > 0:
                    upload_to_s3(df_suspicious, batch_number, is_suspicious=True)
                    print(f"🚨 {len(df_suspicious)} suspicious transactions flagged!")

                # Reset batch
                batch = []
                batch_number += 1

    except KeyboardInterrupt:
        print("\n⏹️ Consumer stopped by user")
        consumer.close()
        print(f"📊 Total batches processed: {batch_number - 1}")

if __name__ == "__main__":
    run_consumer()