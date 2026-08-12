# Start from Python base image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Copy requirements first (Docker caching)
COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir kafka-python pandas boto3 \
    faker python-dotenv sqlalchemy

# Copy all project files
COPY . .

# Default command
CMD ["python", "src/producer.py"]