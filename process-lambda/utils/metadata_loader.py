import json
import logging
import boto3
from botocore.exceptions import ClientError
 
logger = logging.getLogger()
s3 = boto3.client('s3')
 
 
def load_metadata(source_name, bucket):
    """Reads s3://bucket/config/{source}_metadata.json. Returns None if missing."""
    key = f'config/{source_name}_metadata.json'
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        meta = json.loads(response['Body'].read().decode('utf-8'))
        logger.info(f"Metadata loaded: {len(meta['fields'])} fields defined")
        return meta
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            logger.error(f"Metadata not found: s3://{bucket}/{key}")
            return None
        raise
