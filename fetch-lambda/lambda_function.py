import json
import os
import logging
from datetime import datetime, timezone
import requests
import boto3
from utils.s3_helper import s3_get_json, s3_put_json
 
logger = logging.getLogger()
logger.setLevel(logging.INFO)
 
BUCKET = os.environ.get('BUCKET_NAME', 'elt-project-bucket-kushagra')
 
 
def lambda_handler(event, context):
    """
    Entry point called by EventBridge on schedule.
    1. Load metadata config from S3
    2. Call the Open-Meteo API
    3. Write raw JSON response to S3
    """
    logger.info("FetchLambda started")
    source_name = 'openmeteo'
 
    # Step 1: Load metadata config
    config_key = f'config/{source_name}_metadata.json'
    meta = s3_get_json(BUCKET, config_key)
    if meta is None:
        raise FileNotFoundError(f"Config not found: s3://{BUCKET}/{config_key}")
 
    logger.info(f"Metadata loaded for: {source_name}")
 
    # Step 2: Call the API
    raw_data = _call_api(meta['api_endpoint'], meta['api_params'])
    logger.info(f"API response received")
 
    # Step 3: Write to S3 with timestamp-based key
    now = datetime.now(timezone.utc)
    raw_key = (
        f"raw/{source_name}/"
        f"{now.strftime('%Y/%m/%d')}/"
        f"fetch_{now.strftime('%H_%M')}.json"
    )
 
    s3_put_json(BUCKET, raw_key, raw_data)
    logger.info(f"Raw data written to: {raw_key}")
 
    return {
        'statusCode': 200,
        'source': source_name,
        's3_key': raw_key,
        'message': 'FetchLambda completed successfully'
    }
 
 
def _call_api(endpoint, params):
    """Makes HTTP GET request. Raises on timeout, HTTP errors, or bad JSON."""
    try:
        response = requests.get(endpoint, params=params, timeout=15)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.Timeout:
        logger.error(f"API timeout after 15s: {endpoint}")
        raise
    except requests.exceptions.HTTPError as e:
        logger.error(f"HTTP error {e.response.status_code}: {endpoint}")
        raise
    except requests.exceptions.RequestException as e:
        logger.error(f"API call failed: {e}")
        raise
    except ValueError as e:
        logger.error(f"Invalid JSON in API response: {e}")
        raise
