import logging
from datetime import datetime, timezone
 
logger = logging.getLogger()
 
 
def flatten_records(raw_data, meta):
    """
    Converts nested Open-Meteo response into flat list of dicts.
    Open-Meteo format: { "hourly": { "time": [...], "temperature_2m": [...] } }
    Each index i is paired: time[i] + temperature_2m[i] + ... = one record.
    """
    records = []
    primary_section = meta['fields'][0]['source_path'].split('.')[0]
    primary_key = meta['fields'][0]['source_path'].split('.')[1]
    time_array = raw_data.get(primary_section, {}).get(primary_key, [])
    num_records = len(time_array)
 
    logger.info(f"Flattening {num_records} records")
 
    for i in range(num_records):
        flat = {}
        for field_def in meta['fields']:
            parts = field_def['source_path'].split('.')
            if len(parts) == 2:
                section, key = parts
                arr = raw_data.get(section, {}).get(key, [])
                flat[field_def['source_path']] = arr[i] if i < len(arr) else None
            else:
                flat[field_def['source_path']] = raw_data.get(parts[0])
        records.append(flat)
    return records
 
 
def transform_record(raw_record, meta):
    """Extracts fields, casts types, and adds derived fields per metadata config."""
    output = {}
    for field_def in meta['fields']:
        raw_value = raw_record.get(field_def['source_path'])
        output[field_def['target_field']] = _cast_value(raw_value, field_def['data_type'])
    for t in meta.get('transformations', []):
        if t['type'] == 'add_field':
            if t['value'] == 'CURRENT_UTC':
                output[t['target_field']] = datetime.now(timezone.utc).isoformat()
            else:
                output[t['target_field']] = t['value']
    return output
 
 
def _cast_value(value, data_type):
    """Safe type casting. Returns None for None input. Falls back to string on error."""
    if value is None:
        return None
    try:
        if data_type == 'float':    return float(value)
        if data_type == 'integer':  return int(value)
        if data_type == 'boolean':
            if isinstance(value, str): return value.lower() == 'true'
            return bool(value)
        return str(value)
    except (ValueError, TypeError) as e:
        logger.warning(f"Cast failed for {value!r} to {data_type}: {e} — writing as string")
        return str(value)
