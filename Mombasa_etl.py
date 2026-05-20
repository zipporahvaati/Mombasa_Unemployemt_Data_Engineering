
# etl_mombasa_unemployment.py
import pandas as pd
import boto3
from datetime import datetime
import io

# AWS S3 config
AWS_REGION = "us-east-1"
S3_BUCKET_RAW = "mombasa-unemployment-raw"
S3_BUCKET_CLEAN = "mombasa-unemployment-clean"
s3_client = boto3.client('s3', region_name=AWS_REGION)

# Sample ingestion: CSV file (replace with API calls if needed)
def ingest_data(file_path):
    df = pd.read_csv(file_path)
    print(f"[INFO] Loaded {len(df)} records from {file_path}")
    return df

# Data cleaning and transformation
def clean_transform(df):
    # Standardize column names
    df.columns = [col.strip().lower() for col in df.columns]

    # Remove duplicates
    df = df.drop_duplicates()

    # Handle missing values
    df['gender'] = df['gender'].fillna('Unknown')
    df['sector'] = df['sector'].fillna('Other')
    df['age'] = df['age'].fillna(-1)

    # Convert date fields
    if 'date_reported' in df.columns:
        df['date_reported'] = pd.to_datetime(df['date_reported'], errors='coerce')

    print(f"[INFO] Cleaned {len(df)} records")
    return df

# Upload to S3
def upload_to_s3(df, bucket, key):
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    s3_client.put_object(Bucket=bucket, Key=key, Body=csv_buffer.getvalue())
    print(f"[INFO] Uploaded data to s3://{bucket}/{key}")

# Main ETL flow
def run_etl():
    file_path = "job_data_mombasa.csv"  # Replace with API ingestion if needed
    df_raw = ingest_data(file_path)

    # Save raw data to S3
    raw_key = f"raw/job_data_{datetime.today().strftime('%Y%m%d')}.csv"
    upload_to_s3(df_raw, S3_BUCKET_RAW, raw_key)

    # Clean & transform
    df_clean = clean_transform(df_raw)

    # Save clean data to S3
    clean_key = f"clean/job_data_clean_{datetime.today().strftime('%Y%m%d')}.csv"
    upload_to_s3(df_clean, S3_BUCKET_CLEAN, clean_key)

if __name__ == "__main__":
    run_etl()
