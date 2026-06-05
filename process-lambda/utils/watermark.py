import json
import logging
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
 
logger = logging.getLogger()
s3 = boto3.client('s3')
 
 
def read_watermark(source_name, bucket):
    """Returns last_watermark string, or None if file does not exist (first run)."""
    key = f'state/{source_name}_watermark.json'
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        state = json.loads(response['Body'].read().decode('utf-8'))
        return state.get('last_watermark')
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            return None
        raise
 
 
def write_watermark(source_name, new_watermark, records_written, schema_version, bucket):
    """Overwrites watermark state. Called only AFTER processed file is confirmed written."""
    key = f'state/{source_name}_watermark.json'
    state = {
        'source_name': source_name,
        'last_watermark': new_watermark,
        'last_run_utc': datetime.now(timezone.utc).isoformat(),
        'records_written': records_written,
        'run_status': 'success',
        'schema_version': schema_version
    }
    s3.put_object(
        Bucket=bucket, Key=key,
        Body=json.dumps(state, indent=2).encode('utf-8'),
        ContentType='application/json'
    )
    logger.info(f"Watermark updated: {new_watermark}")
