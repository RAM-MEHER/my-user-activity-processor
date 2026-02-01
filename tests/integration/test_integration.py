import pytest
import json
import uuid
import time
from kafka import KafkaProducer, KafkaConsumer
from src.db_manager import DBManager
from src.config.settings import settings

# Helper to generate unique events
def create_event(user_id="integration_user"):
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "event_type": "integration_test_click",
        "timestamp": "2023-10-27T10:00:00Z",
        "details": {"source": "pytest"}
    }

def test_end_to_end_flow():
    """
    1. Produce a message to Kafka.
    2. Wait for the Processor to handle it.
    3. Check the Database for the update.
    """
    
    # 1. SETUP: Connect to resources
    # Note: Inside the container, we use the internal docker names (kafka:29092)
    producer = KafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    db = DBManager()
    
    # 2. ACT: Send a unique event
    event = create_event()
    print(f"Sending Integration Event: {event['event_id']}")
    producer.send(settings.RAW_EVENTS_TOPIC, event)
    producer.flush()
    
    # 3. WAIT: Give the processor a moment to pick it up
    time.sleep(3) 
    
    # 4. ASSERT: Check Database
    # We check if the event_id was recorded in the idempotency table
    is_processed = db.check_processed_event(event['event_id'])
    assert is_processed is True, "Event ID was not found in processed_events table!"

    # Check if the count was updated
    with db.get_cursor() as cur:
        cur.execute(
            "SELECT event_count FROM daily_event_type_counts WHERE event_type = %s", 
            (event['event_type'],)
        )
        result = cur.fetchone()
        assert result is not None, "Event count row not found!"
        assert result[0] >= 1, "Event count should be at least 1"

    print("Integration Test Passed: DB updated successfully.")