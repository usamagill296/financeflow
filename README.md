markdown
# FinanceFlow Data Platform

A production-grade, end-to-end data engineering platform for real-time financial transaction processing. Built to demonstrate modern data engineering practices including streaming, ETL, cloud storage, data cataloging, and pipeline orchestration.

---

## Architecture

Transaction Generator (Python + Faker)
↓
Apache Kafka
(Real-time Streaming)
↓
Python ETL Consumer
(pandas transformation + Risk Scoring)
↓
AWS S3 Data Lake
(raw/ processed/ suspicious/)
↓
AWS Glue Crawler
(Automatic Schema Discovery)
↓
AWS Athena
(SQL Queries on S3)
↓
Apache Airflow
(Pipeline Orchestration)


---

## Tech Stack

| Category | Tools |
|---|---|
| **Streaming** | Apache Kafka, Zookeeper |
| **Processing** | Python, pandas |
| **Cloud Storage** | AWS S3 |
| **Cataloging** | AWS Glue |
| **Querying** | AWS Athena |
| **Orchestration** | Apache Airflow |
| **Infrastructure** | Terraform (IaC) |
| **Containerization** | Docker, Docker Compose |
| **Version Control** | Git, GitHub |
| **Libraries** | kafka-python, boto3, faker, sqlalchemy |

---

## Project Structure

financeflow/
├── src/
│ ├── producer.py # Generates fake transactions → Kafka
│ ├── consumer.py # Reads Kafka → transforms → uploads to S3
│ └── config.py # Centralized configuration
├── airflow/
│ ├── docker-compose.yml # Airflow setup
│ └── dags/
│ └── financeflow_pipeline.py # Pipeline DAG
├── terraform/
│ └── main.tf # AWS infrastructure (S3, Glue, IAM)
├── docker-compose.yml # Kafka + Zookeeper setup
├── requirements.txt # Python dependencies
└── .gitignore


---

## Key Features

- **Real-time streaming** — Transactions flow through Kafka instantly
- **Fraud detection** — Risk scoring engine flags suspicious transactions
- **Data lake zones** — Raw, processed, and suspicious zones in S3
- **Automatic cataloging** — Glue crawlers discover schema hourly
- **SQL analytics** — Athena queries S3 data directly
- **Pipeline orchestration** — Airflow DAG with automatic retries
- **Infrastructure as Code** — All AWS resources via Terraform

---

## Pipeline Orchestration — Apache Airflow

DAG defined in `airflow/dags/financeflow_pipeline.py`

### DAG Flow

health_check → generate_transactions → process_transactions → verify_quality → notify_completion


### DAG Configuration
- **Schedule:** Hourly (`@hourly`)
- **Retries:** 1 automatic retry
- **Max Active Runs:** 1 (prevents overlapping)

### Tasks
| Task | Description |
|---|---|
| `health_check` | Verifies pipeline is operational |
| `generate_transactions` | Generates financial transactions |
| `process_transactions` | Transforms data using pandas |
| `verify_quality` | Runs data quality checks |
| `notify_completion` | Confirms successful completion |

---

## Fraud Detection

Every transaction receives a risk score (0-100):

| Condition | Risk Points |
|---|---|
| Amount > €5,000 | +40 |
| Suspicious country | +40 |
| Already flagged | +20 |

Transactions with score ≥ 60 → routed to `raw/suspicious/` in S3

---

## Getting Started

### Prerequisites
- Python 3.11+
- Docker Desktop
- AWS CLI configured
- Terraform installed

### 1. Clone Repository
```bash
git clone https://github.com/usamagill296/financeflow.git
cd financeflow
```

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Provision AWS Infrastructure
```bash
cd terraform
terraform init
terraform apply
cd ..
```

### 4. Start Kafka
```bash
docker-compose up -d
```

### 5. Run Pipeline
```bash
# Terminal 1
python src/producer.py

# Terminal 2  
python src/consumer.py
```

### 6. Start Airflow
```bash
cd airflow
docker-compose up -d
# Access at http://localhost:8090
```
markdown
## Docker Containerization

The entire pipeline runs with a single command:

```bash
docker-compose up
```

### Services Started Automatically:
| Service | Container | Port |
|---------|-----------|------|
| Zookeeper | financeflow-zookeeper | 2181 |
| Kafka | financeflow-kafka | 9092 |
| Producer | financeflow-producer | - |
| Consumer | financeflow-consumer | - |

### Startup Order:

Zookeeper (health check) → Kafka (health check) → Producer + Consumer


All services use health checks ensuring each component is truly ready before dependents start.

## CI/CD Pipeline

Every code push triggers automated checks via GitHub Actions:

Push to GitHub
↓
Install Python dependencies
↓
Validate syntax — producer, consumer, config, DAG
↓
Build Docker images
↓
✅ Green = ready to deploy
❌ Red = fix before merging
---

## Sample Output

🚀 Starting FinanceFlow Transaction Producer...
Transaction #1 ✅ Valid: John Smith | €234.50 | Amazon | DE
Transaction #2 🚨 SUSPICIOUS: Sara Khan | €12450.00 | Shell | XX

BATCH 1 SUMMARY
Total Transactions: 100
Total Amount: €92,386.79
Suspicious: 8
High Risk (60+): 8

✅ Uploaded to S3: s3://financeflow-raw-usama/raw/transactions/...
🚨 Uploaded to S3: s3://financeflow-raw-usama/raw/suspicious/...


---

## AWS Athena Queries

```sql
-- Total revenue by country
SELECT country, COUNT(*) as transactions, 
       ROUND(SUM(amount), 2) as total_amount
FROM transactions
GROUP BY country
ORDER BY total_amount DESC;

-- Suspicious transactions review
SELECT * FROM suspicious 
WHERE risk_score >= 60
ORDER BY amount DESC;
```

---

## Author

**Muhammad Usama** — Data Engineer
- GitHub: [github.com/usamagill296](https://github.com/usamagill296)

---

## License

MIT License