import os
import time
import json
import psutil
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

brokers = os.environ.get('KAFKA_BROKERS', 'kafka:9092')
topic_name = os.environ.get('KAFKA_TOPIC', 'cpu_metrics')

def init_topic():
    admin_client = AdminClient({'bootstrap.servers': brokers})
    
    # Wait for brokers to be available
    while True:
        try:
            metadata = admin_client.list_topics(timeout=5.0)
            if metadata is not None:
                break
        except Exception:
            print("Waiting for Kafka to be ready...")
            time.sleep(5)

    topic_metadata = admin_client.list_topics(timeout=5.0)
    if topic_name not in topic_metadata.topics:
        # Create topic with 3 partitions and 1 replication factor
        new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
        fs = admin_client.create_topics([new_topic])
        for topic, f in fs.items():
            try:
                f.result()  # The result itself is None
                print(f"Topic '{topic}' created with 3 partitions.")
            except Exception as e:
                print(f"Failed to create topic '{topic}': {e}")
    else:
        print(f"Topic '{topic_name}' already exists.")

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [partition: {msg.partition()}]")

def produce_metrics():
    producer = Producer({'bootstrap.servers': brokers})
    
    while True:
        cpu_percents = psutil.cpu_percent(interval=1, percpu=True)
        current_time = time.time()
        
        for core_id, percent in enumerate(cpu_percents):
            data = {
                'timestamp': current_time,
                'core_id': core_id,
                'cpu_percent': percent
            }
            
            try:
                # We use the timestamp and core_id as a key to distribute across partitions
                key = f"{core_id}"
                producer.produce(
                    topic_name,
                    key=key.encode('utf-8'),
                    value=json.dumps(data).encode('utf-8'),
                    callback=delivery_report
                )
                print(f"Produced: {data}")
            except Exception as e:
                print(f"Error producing message for core {core_id}: {e}")
                
        producer.poll(0)
            
        time.sleep(2)

if __name__ == '__main__':
    print("Starting producer...")
    init_topic()
    produce_metrics()
