# Write your kafka producer code here
# Write your kafka producer code here
from kafka import KafkaProducer
import time

class Producer:
    def __init__(self, data_path: str, topic: str):
        """
        PARAMETERS:
        - data_path : path to the data file (str)
        - topic    : the Kafka topic to send messages to
       """
        self.data_path = data_path
        self.data = self._load_data() # in this way I only need to modify _load_data if I want to change the data loading logic
        self.topic = topic
        self.producer = KafkaProducer(bootstrap_servers='localhost:9092')
        print("I am created ! - The Producer")
        
    def _load_data(self):
        # Implement data loading logic from the specified data file
        with open(self.data_path, encoding='utf-8') as f:
            return [line.strip() for line in f]
        
    def start(self):
        for record in self.data:
            print(f"Sending record to topic {self.topic}: {record}")
            time.sleep(0.1)  # Optional: Add a delay to simulate real-time streaming
            self.producer.send(self.topic, record.encode('utf-8'))           
            self.producer.flush()  # Ensure all messages are sent before exiting

if __name__ == "__main__":
    producer = Producer(data_path='data/events_dirty.json', topic='raw_topic')
    producer.start()