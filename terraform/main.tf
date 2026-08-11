terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = "eu-central-1"
}

# ── S3 Raw Bucket ────────────────────────────
resource "aws_s3_bucket" "raw" {
  bucket = "financeflow-raw-usama"
  tags = {
    Project     = "FinanceFlow"
    Environment = "Dev"
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

# ── Glue Database ────────────────────────────
resource "aws_glue_catalog_database" "financeflow" {
  name = "financeflow_database"
}

# ── IAM Role for Glue ────────────────────────
resource "aws_iam_role" "glue_role" {
  name = "financeflow-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy_attachment" "glue_s3" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

# ── Glue Crawler — Transactions ──────────────
resource "aws_glue_crawler" "transactions" {
  database_name = aws_glue_catalog_database.financeflow.name
  name          = "financeflow-transactions-crawler"
  role          = aws_iam_role.glue_role.arn

  s3_target {
    path = "s3://${aws_s3_bucket.raw.bucket}/raw/transactions/"
  }

  schedule = "cron(0 * * * ? *)"

  tags = {
    Project = "FinanceFlow"
  }
}

# ── Glue Crawler — Suspicious ────────────────
resource "aws_glue_crawler" "suspicious" {
  database_name = aws_glue_catalog_database.financeflow.name
  name          = "financeflow-suspicious-crawler"
  role          = aws_iam_role.glue_role.arn

  s3_target {
    path = "s3://${aws_s3_bucket.raw.bucket}/raw/suspicious/"
  }

  schedule = "cron(0 * * * ? *)"

  tags = {
    Project = "FinanceFlow"
  }
}