import pytest
from unittest.mock import MagicMock
from src.processor import EventProcessor

# This fixture creates a fake Processor before every test
@pytest.fixture
def processor():
    # Mock (Fake) the DB Manager and Producer
    mock_db = MagicMock()
    mock_producer = MagicMock()
    return EventProcessor(mock_db, mock_producer)

def test_process_valid_event(processor):
    """Test that a perfect event updates the DB and sends a metric."""
    
    # A valid dummy event
    event = {
        "event_id": "123",
        "user_id": "user_1",
        "event_type": "login",
        "timestamp": "2023-10-27T10:00:00Z"
    }
    
    # Tell the mock DB to say "No, I haven't seen this event before"
    processor.db.check_processed_event.return_value = False

    # Run the function
    processor.process_event(event)

    # ASSERTIONS: Check if the right methods were called
    # 1. Did we check for duplicates?
    processor.db.check_processed_event.assert_called_with("123")
    # 2. Did we update the unique users count?
    processor.db.increment_unique_users_count.assert_called()
    # 3. Did we mark the event as processed?
    processor.db.record_processed_event.assert_called_with("123")
    # 4. Did we publish a success metric?
    processor.producer.publish_metrics.assert_called()

def test_process_duplicate_event(processor):
    """Test that we SKIP processing if event_id already exists."""
    
    event = {
        "event_id": "duplicate_123",
        "user_id": "user_1",
        "event_type": "login",
        "timestamp": "2023-10-27T10:00:00Z"
    }

    # Tell the mock DB "Yes, I HAVE seen this event"
    processor.db.check_processed_event.return_value = True

    processor.process_event(event)

    # We should NOT increment counts for a duplicate
    processor.db.increment_unique_users_count.assert_not_called()

def test_missing_field_sends_to_dlq(processor):
    """Test that an event missing 'timestamp' goes to the Dead Letter Queue."""
    
    bad_event = {
        "event_id": "456",
        "user_id": "user_2",
        # Missing 'timestamp' and 'event_type'
    }

    processor.process_event(bad_event)

    # Should send to DLQ
    processor.producer.publish_to_dlq.assert_called()
    # Should NOT update DB
    processor.db.increment_unique_users_count.assert_not_called()