import logging
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
 
logger = logging.getLogger()
cw = boto3.client('cloudwatch', region_name='ap-south-1')
NAMESPACE = 'ELT/Pipeline'
 
 
def log_run_metrics(source_name, total_records, new_records, duration_ms, status):
    """Publishes 4 metrics: TotalRecordsRead, NewRecordsWritten, ProcessingDuration, RunSuccess."""
    dims = [{'Name': 'Source', 'Value': source_name}]
    ts = datetime.now(timezone.utc)
    try:
        cw.put_metric_data(
            Namespace=NAMESPACE,
            MetricData=[
                {'MetricName':'TotalRecordsRead',   'Value':float(total_records),
                 'Unit':'Count',        'Dimensions':dims,'Timestamp':ts},
                {'MetricName':'NewRecordsWritten',  'Value':float(new_records),
                 'Unit':'Count',        'Dimensions':dims,'Timestamp':ts},
                {'MetricName':'ProcessingDuration', 'Value':float(duration_ms),
                 'Unit':'Milliseconds', 'Dimensions':dims,'Timestamp':ts},
                {'MetricName':'RunSuccess',
                 'Value':1.0 if status=='success' else 0.0,
                 'Unit':'Count',        'Dimensions':dims,'Timestamp':ts},
            ]
        )
        logger.info(f"Metrics: total={total_records}, new={new_records}, "
                    f"duration={duration_ms}ms, status={status}")
    except ClientError as e:
        logger.warning(f"CloudWatch publish failed (non-fatal): {e}")
