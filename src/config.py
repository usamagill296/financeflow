import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# ── Kafka Settings ───────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC_TRANSACTIONS = 'financeflow-transactions'
KAFKA_TOPIC_DEAD_LETTER = 'financeflow-dead-letter'

# ── AWS Settings ─────────────────────────────
AWS_REGION = os.getenv('AWS_DEFAULT_REGION', 'eu-central-1')
AWS_BUCKET_RAW = 'financeflow-raw-usama'
AWS_BUCKET_PROCESSED = 'financeflow-processed-usama'
AWS_GLUE_DATABASE = 'financeflow_database'

# ── Pipeline Settings ────────────────────────
BATCH_SIZE = 100
SLEEP_SECONDS = 1

# ── Fraud Detection Thresholds ───────────────
MAX_TRANSACTION_AMOUNT = 10000
SUSPICIOUS_COUNTRIES = ['XX', 'YY']
MAX_TRANSACTIONS_PER_MINUTE = 10