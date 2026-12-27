"""Optional Kafka adapter. Offset is committed only after persistence or dead-letter handling."""
import os
from app import Pipeline
def main():
    from kafka import KafkaConsumer
    pipeline=Pipeline(os.getenv('PIPELINE_DB','pipeline.db'))
    consumer=KafkaConsumer(os.getenv('KAFKA_TOPIC','sales-events'),bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP','localhost:9092').split(','),group_id='sales-pipeline',enable_auto_commit=False,auto_offset_reset='earliest',max_poll_records=1)
    try:
        for message in consumer:
            print(pipeline.stream([message.value.decode('utf-8',errors='replace')]),flush=True)
            consumer.commit()
    finally:consumer.close()
if __name__=='__main__':main()
