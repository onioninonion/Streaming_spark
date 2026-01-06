import json
from kafka import KafkaConsumer

def consume_one():
    consumer = KafkaConsumer(
        'guitars',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='check-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=5000
    )
    
    print("Checking for messages in 'guitars' topic...")
    found = False
    for message in consumer:
        print(f"Received: {message.value}")
        found = True
        break
    
    if not found:
        print("No messages found within timeout.")
    
    consumer.close()

if __name__ == "__main__":
    consume_one()
