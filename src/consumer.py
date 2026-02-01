import json
from kafka import KafkaConsumer
from config.settings import settings

class UserActivityConsumer:
    def __init__(self, processor):
        self.processor = processor
        self.consumer = KafkaConsumer(
            settings.RAW_EVENTS_TOPIC,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest', # Start from beginning if no history
            enable_auto_commit=True,
            group_id='activity-processor-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

    def start_consuming(self):
        print(f"Listening for messages on topic: {settings.RAW_EVENTS_TOPIC}...")
        
        try:
            for message in self.consumer:
                print(f"Received event: {message.value}")
                self.processor.process_event(message.value)
        except Exception as e:
            print(f"Consumer crashed: {e}")