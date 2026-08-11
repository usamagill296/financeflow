import json
import time
import random
import uuid
from faker import Faker
from kafka import KafkaProducer
from datetime import datetime
import sys
import os

# Import config from same folder
from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_TRANSACTIONS,
    KAFKA_TOPIC_DEAD_LETTER,
    SLEEP_SECONDS,
    MAX_TRANSACTION_AMOUNT
)


# Initialize Faker
fake = Faker()

# ── Transaction Types ────────────────────────
TRANSACTION_TYPES = [
    'purchase',
    'refund',
    'transfer',
    'withdrawal',
    'deposit'
]

# ── Merchants ────────────────────────────────
MERCHANTS = [
    'Amazon', 'Netflix', 'Spotify',
    'Zalando', 'REWE', 'Lidl',
    'Shell', 'McDonald\'s', 'Apple',
    'Google', 'Microsoft', 'Steam'
]

# ── Countries ────────────────────────────────
COUNTRIES = [
    'DE', 'FR', 'UK', 'NL', 'ES',
    'IT', 'PL', 'SE', 'NO', 'DK',
    'XX', 'YY'  # suspicious countries
]

def generate_transaction():
    """
    Generate one realistic fake financial transaction

    Returns:
        dict: transaction data
    """
    # Occasionally generate suspicious transaction
    is_suspicious = random.random() < 0.05  # 5% chance

    amount = round(random.uniform(1, 15000 if is_suspicious else 500), 2)
    country = random.choice(['XX', 'YY'] if is_suspicious else COUNTRIES[:10])

    transaction = {
        'transaction_id': str(uuid.uuid4()),
        'customer_id': fake.uuid4(),
        'customer_name': fake.name(),
        'customer_email': fake.email(),
        'amount': amount,
        'currency': 'EUR',
        'transaction_type': random.choice(TRANSACTION_TYPES),
        'merchant': random.choice(MERCHANTS),
        'country': country,
        'timestamp': datetime.now().isoformat(),
        'card_last_four': fake.credit_card_number()[-4:],
        'is_suspicious': is_suspicious,
        'status': 'pending'
    }
    return transaction

def validate_transaction(transaction):
    """
    Basic validation before sending to Kafka

    Returns:
        tuple: (is_valid, reason)
    """
    # Check required fields
    if not transaction.get('transaction_id'):
        return False, "Missing transaction_id"

    # Check amount
    if transaction['amount'] <= 0:
        return False, "Invalid amount"

    # Check currency
    if transaction['currency'] not in ['EUR', 'USD', 'GBP']:
        return False, "Invalid currency"

    return True, "Valid"

def create_producer():
    """
    Connect to Kafka with retry logic

    Returns:
        KafkaProducer: connected producer
    """
    retries = 10
    for i in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                key_serializer=lambda x: x.encode('utf-8') if x else None
            )
            print("✅ Connected to Kafka successfully!")
            return producer
        except Exception as e:
            print(f"⏳ Kafka not ready... attempt {i+1}/{retries}. Waiting 10 seconds...")
            time.sleep(10)
    raise Exception("❌ Could not connect to Kafka after multiple attempts")

def run_producer():
    """
    Main function — generates and sends transactions to Kafka
    """
    print("🚀 Starting FinanceFlow Transaction Producer...")
    print(f"📡 Sending to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"📨 Topic: {KAFKA_TOPIC_TRANSACTIONS}")
    print("-" * 60)

    producer = create_producer()
    transaction_count = 0

    try:
        while True:
            # Generate transaction
            transaction = generate_transaction()

            # Validate transaction
            is_valid, reason = validate_transaction(transaction)

            if is_valid:
                # Send to main topic
                producer.send(
                    KAFKA_TOPIC_TRANSACTIONS,
                    key=transaction['customer_id'],
                    value=transaction
                )
                transaction_count += 1
                status = "🚨 SUSPICIOUS" if transaction['is_suspicious'] else "✅ Valid"
                print(f"Transaction #{transaction_count} {status}: "
                      f"{transaction['customer_name']} | "
                      f"€{transaction['amount']} | "
                      f"{transaction['merchant']} | "
                      f"{transaction['country']}")
            else:
                # Send to dead letter topic
                transaction['error_reason'] = reason
                producer.send(
                    KAFKA_TOPIC_DEAD_LETTER,
                    key=transaction['customer_id'],
                    value=transaction
                )
                print(f"❌ Invalid transaction sent to dead letter: {reason}")

            time.sleep(SLEEP_SECONDS)

    except KeyboardInterrupt:
        print("\n⏹️ Producer stopped by user")
        producer.close()
        print(f"📊 Total transactions sent: {transaction_count}")

if __name__ == "__main__":
    run_producer()