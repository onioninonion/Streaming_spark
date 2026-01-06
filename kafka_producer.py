import json
import time
from kafka import KafkaProducer

def produce_guitar_data():
    # Initialize Kafka Producer
    # Assuming Kafka is running on localhost:9092
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    topic = 'guitars'
    
    # Data to be sent
    guitar_data = {
        "id": 0, 
        "model": "EDS-1275", 
        "make": "Gibson", 
        "guitarType": "Electric double-necked"
    }

    print(f"Producing data to topic '{topic}': {guitar_data}")
    
    try:
        # Send data
        producer.send(topic, guitar_data)
        producer.flush()
        print("Data sent successfully.")
    except Exception as e:
        print(f"Error producing data: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    produce_guitar_data()
