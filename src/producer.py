import json
from kafka import KafkaProducer
from config.settings import settings

class MetricsProducer:
    def __init__(self):
        # Initialize the Kafka Producer
        # value_serializer ensures we automatically turn Dictionaries into JSON bytes
        self.producer = KafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

    def publish_metrics(self, metric_data):
        """Sends the processed metrics to the output topic."""
        try:
            self.producer.send(settings.PROCESSED_METRICS_TOPIC, metric_data)
            self.producer.flush() # Force the message to be sent immediately
            print(f"Produced metric: {metric_data}")
        except Exception as e:
            print(f"Failed to publish metric: {e}")

    def publish_to_dlq(self, invalid_message, error_reason):
        """Sends bad messages to the Dead Letter Queue (DLQ)."""
        dlq_data = {
            "original_message": invalid_message,
            "error": str(error_reason)
        }
        try:
            self.producer.send(settings.DLQ_TOPIC, dlq_data)
            self.producer.flush()
            print(f"Sent to DLQ: {error_reason}")
        except Exception as e:
            print(f"Failed to send to DLQ: {e}")