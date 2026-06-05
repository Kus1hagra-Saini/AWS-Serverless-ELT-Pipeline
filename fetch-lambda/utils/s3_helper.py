import json
import logging
import boto3
from botocore.exceptions import ClientError
 
logger = logging.getLogger()
s3_client = boto3.client('s3')
 
 
def s3_get_json(bucket, key):
    """Reads a JSON file from S3. Returns None if key does not exist."""
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
        body = response['Body'].read().decode('utf-8')
        return json.loads(body)
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'NoSuchKey':
            logger.warning(f"S3 key not found: s3://{bucket}/{key}")
            return None
        logger.error(f"S3 GetObject failed for {key}: {e}")
        raise
 
 
def s3_put_json(bucket, key, data):
    """Serialises a Python dict/list to JSON and writes it to S3."""
    try:
        body = json.dumps(data, indent=2, ensure_ascii=False)
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body.encode('utf-8'),
            ContentType='application/json'
        )
        logger.info(f"Written to s3://{bucket}/{key} ({len(body)} bytes)")
    except ClientError as e:
        logger.error(f"S3 PutObject failed for {key}: {e}")
        raise
