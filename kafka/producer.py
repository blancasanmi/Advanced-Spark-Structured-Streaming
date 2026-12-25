# Write your kafka producer code here
# Write your kafka producer code here
from kafka import KafkaProducer
import time
import pandas as pd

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
        if self.data_path.endswith('.csv'):
            return pd.read_csv(self.data_path).to_dict(orient='records')
        elif self.data_path.endswith('.json'):
            return pd.read_json(self.data_path).to_dict(orient='records')
        else:
            raise ValueError("Unsupported file format. Please provide a CSV or JSON file.")
        
    def start(self):
        for record in self.data:
            print(f"Sending record to topic {self.topic}: {record}")
            time.sleep(1)  # Optional: Add a delay to simulate real-time streaming
            self.producer.send(self.topic, record.encode('utf-8'))           
            self.producer.flush()  # Ensure all messages are sent before exiting

if __name__ == "__main__":
    producer = Producer(data_path='data/events_dirty.json', topic='valid_topic')
    producer.start()