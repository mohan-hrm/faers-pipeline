FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy pipeline code
COPY ingestion/ ./ingestion/
COPY warehouse/ ./warehouse/

# Default: run ingestion then load to BigQuery
CMD ["sh", "-c", "python ingestion/ingest_faers.py && python warehouse/load_to_bigquery.py"]
