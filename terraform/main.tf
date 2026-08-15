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
# ── SNS Topic for Fraud Alerts ───────────────
resource "aws_sns_topic" "fraud_alerts" {
  name = "financeflow-fraud-alerts"

  tags = {
    Project = "FinanceFlow"
  }
}

# ── IAM Role for Lambda ──────────────────────
resource "aws_iam_role" "lambda_role" {
  name = "financeflow-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy_attachment" "lambda_s3" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

resource "aws_iam_role_policy_attachment" "lambda_sns" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSNSFullAccess"
}

# ── Package Lambda Code ──────────────────────
data "archive_file" "lambda_zip" {
  type        = "zip"
  source_file = "../lambda/fraud_detector.py"
  output_path = "../lambda/fraud_detector.zip"
}

# ── Lambda Function ──────────────────────────
resource "aws_lambda_function" "fraud_detector" {
  filename         = data.archive_file.lambda_zip.output_path
  function_name    = "financeflow-fraud-detector"
  role             = aws_iam_role.lambda_role.arn
  handler          = "fraud_detector.lambda_handler"
  runtime          = "python3.11"
  timeout          = 60
  source_code_hash = data.archive_file.lambda_zip.output_base64sha256

  environment {
    variables = {
      SNS_TOPIC_ARN = aws_sns_topic.fraud_alerts.arn
    }
  }

  tags = {
    Project = "FinanceFlow"
  }
}

# ── S3 Trigger for Lambda ────────────────────
resource "aws_lambda_permission" "s3_trigger" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.fraud_detector.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.raw.arn
}

resource "aws_s3_bucket_notification" "lambda_trigger" {
  bucket = aws_s3_bucket.raw.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.fraud_detector.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "raw/transactions/"
  }

  depends_on = [aws_lambda_permission.s3_trigger]
}