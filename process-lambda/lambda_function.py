import json
import os
import logging
from datetime import datetime, timezone
import boto3
 
from utils.metadata_loader import load_metadata
from utils.watermark import read_watermark, write_watermark
from utils.transformer import flatten_records, transform_record
from utils.schema_handler import check_schema_evolution
from utils.cloudwatch_logger import log_run_metrics
 
logger = logging.getLogger()
logger.setLevel(logging.INFO)
 
BUCKET = os.environ.get('BUCKET_NAME', 'elt-project-bucket-kushagra')
 
 
def lambda_handler(event, context):
    run_start = datetime.now(timezone.utc)
    logger.info("ProcessLambda started")
 
    # Step 1: Get raw file key from S3 trigger event
    try:
        raw_key = event['Records'][0]['s3']['object']['key']
    except (KeyError, IndexError) as e:
        logger.error(f"Invalid S3 event: {e}")
        raise
 
    source_name = raw_key.split('/')[1]
    logger.info(f"Processing: s3://{BUCKET}/{raw_key}, source: {source_name}")
 
    # Step 2: Load metadata config
    meta = load_metadata(source_name, BUCKET)
    if meta is None:
        raise FileNotFoundError(f"Missing config for source: {source_name}")
 
    # Step 3: Load watermark (None on first run = full load)
    last_watermark = read_watermark(source_name, BUCKET)
    if last_watermark:
        logger.info(f"Watermark: {last_watermark}")
    else:
        logger.info("No watermark — first run, full load mode")
 
    # Step 4: Load raw JSON file
    s3 = boto3.client('s3')
    raw_obj = s3.get_object(Bucket=BUCKET, Key=raw_key)
    raw_data = json.loads(raw_obj['Body'].read().decode('utf-8'))
 
    # Step 5: Flatten API response into list of records
    all_records = flatten_records(raw_data, meta)
    logger.info(f"Total records in raw file: {len(all_records)}")
 
    # Step 6: Filter by watermark
    wm_field = meta['watermark_field']
    if last_watermark:
        new_records = [r for r in all_records if r.get(wm_field, '') > last_watermark]
    else:
        new_records = all_records
 
    logger.info(f"New records after filter: {len(new_records)}")
 
    if not new_records:
        logger.info("No new records. Exiting cleanly.")
        log_run_metrics(source_name, len(all_records), 0,
            int((datetime.now(timezone.utc)-run_start).total_seconds()*1000), 'no_new_data')
        return {'statusCode': 200, 'message': 'no_new_data', 'records_written': 0}
 
    # Step 7: Transform records
    output_records = [transform_record(r, meta) for r in new_records]
    logger.info(f"Transformed {len(output_records)} records")
 
    # Step 8: Check schema evolution
    schema_version = check_schema_evolution(output_records[0], source_name, BUCKET)
    logger.info(f"Schema version: {schema_version}")
 
    # Step 9: Write processed output
    now = datetime.now(timezone.utc)
    # FIXED — writes JSON Lines (one JSON object per line), correct for Athena JsonSerDe
    out_key = (
        f"processed/{source_name}/"
        f"{now.strftime('%Y/%m/%d')}/"
        f"batch_{now.strftime('%H_%M')}.json"
    )
    jsonlines_body = '\n'.join(
        json.dumps(record, ensure_ascii=False) for record in output_records
    )
    s3.put_object(
        Bucket=BUCKET, Key=out_key,
        Body=jsonlines_body.encode('utf-8'),
        ContentType='application/json'
    )
    logger.info(f"Written: s3://{BUCKET}/{out_key}")
 
    # Step 10: Update watermark AFTER successful write
    new_watermark = max(r[wm_field] for r in output_records)
    write_watermark(source_name, new_watermark, len(output_records), schema_version, BUCKET)
 
    # Step 11: Log metrics
    duration_ms = int((datetime.now(timezone.utc) - run_start).total_seconds() * 1000)
    log_run_metrics(source_name, len(all_records), len(output_records), duration_ms, 'success')
 
    logger.info(f"ProcessLambda done. Duration: {duration_ms}ms")
    return {
        'statusCode': 200,
        'records_written': len(output_records),
        's3_key': out_key,
        'schema_version': schema_version
    }
