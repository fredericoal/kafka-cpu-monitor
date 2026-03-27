import os
import json
from confluent_kafka import Consumer, KafkaError, KafkaException

brokers = os.environ.get('KAFKA_BROKERS', 'kafka:9092')
topic_name = os.environ.get('KAFKA_TOPIC', 'cpu_metrics')
group_id = os.environ.get('KAFKA_GROUP_ID', 'metrics_consumer_group')

def consume_metrics():
    conf = {
        'bootstrap.servers': brokers,
        'group.id': group_id,
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(conf)
    
    # Wait until topic exists
    while True:
        try:
            metadata = consumer.list_topics(timeout=5.0)
            if metadata and topic_name in metadata.topics:
                break
        except Exception:
            pass
        print("Waiting for topic to be created...")
        import time
        time.sleep(2)

    consumer.subscribe([topic_name])

    print("Started consuming messages...")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition event
                    continue
                else:
                    raise KafkaException(msg.error())
            
            value = msg.value().decode('utf-8')
            partition = msg.partition()
            offset = msg.offset()
            data = json.loads(value)
            
            print(f"Consumed message from partition {partition} (offset {offset}): {data}")
            
    except KeyboardInterrupt:
        print("Aborted by user")
    finally:
        consumer.close()

if __name__ == '__main__':
    consume_metrics()
