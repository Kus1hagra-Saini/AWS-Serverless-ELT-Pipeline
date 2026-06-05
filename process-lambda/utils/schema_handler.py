import json
import re
import logging
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
 
logger = logging.getLogger()
s3 = boto3.client('s3')
 
 
def check_schema_evolution(sample_record, source_name, bucket):
    """
    Compares incoming record keys against stored schema snapshot.
    Returns current schema version string.
    """
    current_version, known_fields = _get_latest_schema(source_name, bucket)
    incoming_keys = set(sample_record.keys())
 
    # First run: create initial snapshot
    if current_version is None:
        logger.info("Creating initial schema snapshot v1")
        _write_snapshot(source_name, 'v1', None, 'initial_schema',
                        incoming_keys, sample_record, bucket)
        return 'v1'
 
    known_keys = set(known_fields.keys())
 
    # Detect new columns
    new_cols = incoming_keys - known_keys
    if new_cols:
        new_version = _bump_version(current_version)
        logger.warning(f"NEW COLUMNS detected: {new_cols} — bumping to {new_version}")
        logger.warning("Historical files NOT modified. New schema from this batch forward.")
        _write_snapshot(source_name, new_version, current_version,
                        'new_columns_detected', incoming_keys,
                        sample_record, bucket, new_cols=new_cols)
        return new_version
 
    # Detect removed columns (log only, no version bump)
    removed_cols = known_keys - incoming_keys
    if removed_cols:
        logger.warning(f"Missing columns (writing null): {removed_cols}")
 
    return current_version
 
 
def _get_latest_schema(source_name, bucket):
    """Lists schema-log/ and returns (version, fields_dict) of latest snapshot."""
    prefix = f'schema-log/{source_name}_schema_'
    try:
        resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        contents = resp.get('Contents', [])
        if not contents:
            return None, {}
        keys = sorted(
            [obj['Key'] for obj in contents],
            key=lambda k: int(re.search(r'v(\d+)', k).group(1))
        )
        latest = s3.get_object(Bucket=bucket, Key=keys[-1])
        snapshot = json.loads(latest['Body'].read().decode('utf-8'))
        return snapshot['version'], snapshot['fields']
    except ClientError as e:
        logger.error(f"Error reading schema: {e}")
        return None, {}
 
 
def _bump_version(v):
    n = int(re.search(r'\d+', v).group())
    return f'v{n+1}'
 
 
def _write_snapshot(source_name, version, prev_version, reason,
                    field_keys, sample_record, bucket, new_cols=None):
    """Writes a new schema snapshot JSON to S3 schema-log/."""
    fields = {}
    for key in sorted(field_keys):
        val = sample_record.get(key)
        if isinstance(val, float):    dtype = 'float'
        elif isinstance(val, int):    dtype = 'integer'
        elif isinstance(val, bool):   dtype = 'boolean'
        else:                         dtype = 'string'
        added = version if (new_cols and key in new_cols) else (prev_version or version)
        fields[key] = {'data_type': dtype, 'nullable': val is None, 'added_in': added}
 
    snapshot = {
        'source_name': source_name,
        'version': version,
        'created_at': datetime.now(timezone.utc).isoformat(),
        'previous_version': prev_version,
        'evolution_reason': reason,
        'fields': fields
    }
    key = f'schema-log/{source_name}_schema_{version}.json'
    s3.put_object(Bucket=bucket, Key=key,
                  Body=json.dumps(snapshot, indent=2).encode('utf-8'),
                  ContentType='application/json')
    logger.info(f"Schema snapshot: s3://{bucket}/{key}")
