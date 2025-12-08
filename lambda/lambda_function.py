import json
import base64
import boto3
from databricks import sql
import os
from datetime import datetime

# Environment variables
DATABRICKS_HOST = os.environ['DATABRICKS_HOST']
DATABRICKS_TOKEN = os.environ['DATABRICKS_TOKEN']
DATABRICKS_HTTP_PATH = os.environ['DATABRICKS_HTTP_PATH']
DATABRICKS_CATALOG = os.environ.get('DATABRICKS_CATALOG', 'main')
DATABRICKS_SCHEMA = os.environ.get('DATABRICKS_SCHEMA', 'default')
DATABRICKS_TABLE = os.environ.get('DATABRICKS_TABLE', 'audit_events')

def lambda_handler(event, context):
    """
    Lambda handler for MSK Kafka consumer
    Processes messages in batches and writes to Databricks
    """
    print(f"Received event with {len(event.get('records', {}))} partitions")
    
    # Track all messages to process
    all_messages = []
    failed_records = []
    
    # Extract messages from Kafka event
    for topic, partitions in event.get('records', {}).items():
        for partition in partitions:
            for record in partition:
                try:
                    # Decode the Kafka message
                    msg_value = base64.b64decode(record['value']).decode('utf-8')
                    msg_data = json.loads(msg_value)
                    
                    # Add metadata
                    msg_data['_kafka_topic'] = record.get('topic', topic)
                    msg_data['_kafka_partition'] = record.get('partition')
                    msg_data['_kafka_offset'] = record.get('offset')
                    msg_data['_kafka_timestamp'] = record.get('timestamp')
                    msg_data['_processed_at'] = datetime.utcnow().isoformat()
                    
                    all_messages.append(msg_data)
                except Exception as e:
                    print(f"Error parsing message at offset {record.get('offset')}: {str(e)}")
                    failed_records.append({
                        'topic': record.get('topic', topic),
                        'partition': record.get('partition'),
                        'offset': record.get('offset'),
                        'error': str(e)
                    })
                    continue
    
    if not all_messages:
        print("No messages to process")
        if failed_records:
            print(f"Failed to parse {len(failed_records)} records")
            # If all records failed to parse, raise exception to trigger retry/DLQ
            raise Exception(f"All {len(failed_records)} records failed to parse")
        return {'statusCode': 200, 'body': 'No messages processed'}
    
    print(f"Total messages to process: {len(all_messages)}")
    
    # Process messages in batches of 100
    batch_size = 100
    total_written = 0
    
    try:
        # Connect to Databricks
        conn = sql.connect(
            server_hostname=DATABRICKS_HOST,
            http_path=DATABRICKS_HTTP_PATH,
            access_token=DATABRICKS_TOKEN
        )
        cursor = conn.cursor()
        
        # Process in batches
        for i in range(0, len(all_messages), batch_size):
            # Check remaining time - exit if less than 60 seconds
            remaining_time = context.get_remaining_time_in_millis() / 1000
            if remaining_time < 60:
                print(f"Remaining time ({remaining_time}s) less than 60s. Exiting gracefully.")
                print(f"Processed {total_written} out of {len(all_messages)} messages")
                cursor.close()
                conn.close()
                return {
                    'statusCode': 206,
                    'body': f'Partial processing: {total_written}/{len(all_messages)} messages written',
                    'partialFailure': True
                }
            
            batch = all_messages[i:i + batch_size]
            write_to_databricks(cursor, batch)
            total_written += len(batch)
            print(f"Written batch {i//batch_size + 1}: {len(batch)} messages (Total: {total_written})")
        
        cursor.close()
        conn.close()
        
        print(f"Successfully processed all {total_written} messages")
        
        # Report any parsing failures but don't fail the batch
        if failed_records:
            print(f"Warning: {len(failed_records)} records failed to parse but batch succeeded")
        
        return {
            'statusCode': 200,
            'body': f'Successfully processed {total_written} messages',
            'failedRecords': len(failed_records)
        }
        
    except Exception as e:
        print(f"Error writing to Databricks: {str(e)}")
        # Re-raise to trigger Lambda retry mechanism and eventual DLQ
        raise


def write_to_databricks(cursor, messages):
    """
    Write messages to Databricks table with VARIANT datatype
    """
    table_name = f"{DATABRICKS_CATALOG}.{DATABRICKS_SCHEMA}.{DATABRICKS_TABLE}"
    
    # Create table if not exists (using VARIANT for flexible JSON storage)
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        id STRING,
        data VARIANT,
        kafka_topic STRING,
        kafka_partition INT,
        kafka_offset BIGINT,
        kafka_timestamp BIGINT,
        processed_at TIMESTAMP
    )
    """
    cursor.execute(create_table_sql)
    
    # Prepare insert statements
    for msg in messages:
        # Extract metadata
        kafka_topic = msg.pop('_kafka_topic', None)
        kafka_partition = msg.pop('_kafka_partition', None)
        kafka_offset = msg.pop('_kafka_offset', None)
        kafka_timestamp = msg.pop('_kafka_timestamp', None)
        processed_at = msg.pop('_processed_at', None)
        
        # Generate ID if not present
        msg_id = msg.get('id', f"{kafka_topic}_{kafka_partition}_{kafka_offset}")
        
        # Convert message to JSON string for VARIANT
        data_json = json.dumps(msg)
        
        insert_sql = f"""
        INSERT INTO {table_name} 
        (id, data, kafka_topic, kafka_partition, kafka_offset, kafka_timestamp, processed_at)
        VALUES (
            '{msg_id}',
            PARSE_JSON('{data_json.replace("'", "''")}'),
            '{kafka_topic}',
            {kafka_partition if kafka_partition is not None else 'NULL'},
            {kafka_offset if kafka_offset is not None else 'NULL'},
            {kafka_timestamp if kafka_timestamp is not None else 'NULL'},
            '{processed_at}'
        )
        """
        cursor.execute(insert_sql)