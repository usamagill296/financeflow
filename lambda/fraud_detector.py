# FinanceFlow Fraud Detector v2
from urllib.parse import unquote_plus
import json
import boto3
import os
from datetime import datetime

# AWS clients
s3 = boto3.client('s3')
sns = boto3.client('sns', region_name='eu-central-1')

# Configuration
SUSPICIOUS_THRESHOLD = 60
SNS_TOPIC_ARN = os.getenv('SNS_TOPIC_ARN', '')

def calculate_risk_score(transaction):
    """
    Calculate fraud risk score for transaction
    
    Returns score 0-100:
    → 0-40:  Low risk
    → 41-60: Medium risk  
    → 61-100: High risk — alert!
    """
    score = 0

    # High amount = higher risk
    amount = float(transaction.get('amount', 0))
    if amount > 5000:
        score += 40
    elif amount > 1000:
        score += 20

    # Suspicious country
    suspicious_countries = ['XX', 'YY']
    if transaction.get('country') in suspicious_countries:
        score += 40

    # Already flagged
    if transaction.get('is_suspicious', False):
        score += 20

    return min(score, 100)

def validate_transaction(transaction):
    """
    Validate transaction format and values
    
    Returns (is_valid, reason)
    """
    # Check required fields
    required_fields = ['transaction_id', 'amount', 'currency', 'country']
    for field in required_fields:
        if field not in transaction:
            return False, f"Missing required field: {field}"

    # Validate amount
    try:
        amount = float(transaction['amount'])
        if amount <= 0:
            return False, "Amount must be positive"
    except ValueError:
        return False, "Invalid amount format"

    # Validate currency
    valid_currencies = ['EUR', 'USD', 'GBP']
    if transaction.get('currency') not in valid_currencies:
        return False, f"Invalid currency: {transaction.get('currency')}"

    return True, "Valid"

def send_fraud_alert(transaction, risk_score):
    """
    Send SNS alert for high risk transactions
    """
    if not SNS_TOPIC_ARN:
        print("⚠️ No SNS topic configured — skipping alert")
        return

    message = {
        'alert_type': 'FRAUD_DETECTED',
        'transaction_id': transaction.get('transaction_id'),
        'customer': transaction.get('customer_name'),
        'amount': transaction.get('amount'),
        'country': transaction.get('country'),
        'risk_score': risk_score,
        'timestamp': datetime.now().isoformat()
    }

    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"🚨 High Risk Transaction Detected — Score: {risk_score}",
        Message=json.dumps(message, indent=2)
    )
    print(f"🚨 Fraud alert sent for transaction: {transaction.get('transaction_id')}")

def lambda_handler(event, context):
    """
    Main Lambda function — triggered by S3 event
    
    This runs automatically when a file lands in S3!
    """
    print("🚀 FinanceFlow Fraud Detector Lambda started")
    print(f"📦 Event: {json.dumps(event)}")

    results = {
        'processed': 0,
        'valid': 0,
        'invalid': 0,
        'high_risk': 0,
        'alerts_sent': 0
    }

    try:
        # Get S3 bucket and file from event
        for record in event.get('Records', []):
            bucket = record['s3']['bucket']['name']
            key = unquote_plus(record['s3']['object']['key'])

            print(f"📂 Processing file: s3://{bucket}/{key}")

            # Read file from S3
            response = s3.get_object(Bucket=bucket, Key=key)
            content = response['Body'].read().decode('utf-8')

            # Process each transaction (one per line — JSON lines format)
            transactions = []
            for line in content.strip().split('\n'):
                if line:
                    try:
                        transaction = json.loads(line)
                        transactions.append(transaction)
                    except json.JSONDecodeError:
                        print(f"⚠️ Could not parse line: {line}")

            print(f"📊 Found {len(transactions)} transactions to validate")

            # Validate and score each transaction
            validation_results = []
            for transaction in transactions:
                results['processed'] += 1

                # Validate format
                is_valid, reason = validate_transaction(transaction)

                # Calculate risk score
                risk_score = calculate_risk_score(transaction)

                # Add validation results to transaction
                transaction['lambda_validated'] = True
                transaction['is_valid'] = is_valid
                transaction['validation_reason'] = reason
                transaction['risk_score'] = risk_score
                transaction['risk_level'] = (
                    'HIGH' if risk_score >= 60
                    else 'MEDIUM' if risk_score >= 40
                    else 'LOW'
                )
                transaction['validated_at'] = datetime.now().isoformat()

                if is_valid:
                    results['valid'] += 1
                else:
                    results['invalid'] += 1

                # Send alert for high risk
                if risk_score >= SUSPICIOUS_THRESHOLD:
                    results['high_risk'] += 1
                    send_fraud_alert(transaction, risk_score)
                    results['alerts_sent'] += 1

                validation_results.append(transaction)

                print(f"{'🚨' if risk_score >= 60 else '✅'} "
                      f"{transaction.get('customer_name', 'Unknown')} | "
                      f"€{transaction.get('amount')} | "
                      f"Risk: {risk_score} ({transaction['risk_level']})")

            # Save validated results back to S3
            validated_key = key.replace('raw/', 'validated/')
            validated_content = '\n'.join(
                json.dumps(t) for t in validation_results
            )

            s3.put_object(
                Bucket=bucket,
                Key=validated_key,
                Body=validated_content,
                ContentType='application/json'
            )

            print(f"✅ Saved validated results to: s3://{bucket}/{validated_key}")

    except Exception as e:
        print(f"❌ Lambda error: {str(e)}")
        raise

    # Summary
    print(f"\n{'='*50}")
    print(f"LAMBDA EXECUTION SUMMARY")
    print(f"{'='*50}")
    print(f"Processed:   {results['processed']}")
    print(f"Valid:       {results['valid']}")
    print(f"Invalid:     {results['invalid']}")
    print(f"High Risk:   {results['high_risk']}")
    print(f"Alerts Sent: {results['alerts_sent']}")
    print(f"{'='*50}")

    return {
        'statusCode': 200,
        'body': json.dumps(results)
    }