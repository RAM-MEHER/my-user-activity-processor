import json
from datetime import datetime

class EventProcessor:
    def __init__(self, db_manager, metrics_producer):
        self.db = db_manager
        self.producer = metrics_producer

    def process_event(self, event_data):
        # 1. VALIDATION: Check for required fields
        required_fields = ['event_id', 'user_id', 'event_type', 'timestamp']
        for field in required_fields:
            if field not in event_data:
                print(f"Missing field {field}, sending to DLQ")
                self.producer.publish_to_dlq(event_data, f"Missing field: {field}")
                return

        event_id = event_data['event_id']
        event_type = event_data['event_type']
        
        # Parse Timestamp (Assume ISO 8601 format like "2023-10-27T10:00:00Z")
        try:
            dt_object = datetime.fromisoformat(event_data['timestamp'].replace('Z', '+00:00'))
            report_date = dt_object.date()
        except ValueError:
            self.producer.publish_to_dlq(event_data, "Invalid timestamp format")
            return

        # 2. IDEMPOTENCY: Check if we already processed this event ID
        if self.db.check_processed_event(event_id):
            print(f"Skipping duplicate event: {event_id}")
            return

        # 3. AGGREGATION: Update Database
        try:
            # Update unique users count
            self.db.increment_unique_users_count(report_date)
            
            # Update event type count
            self.db.increment_event_type_count(report_date, event_type)
            
            # Mark event as processed so we don't do it again
            self.db.record_processed_event(event_id)

            # 4. PUBLISH: Send updated metrics to Kafka
            metric_message = {
                "date": str(report_date),
                "updated_metric": "daily_stats",
                "trigger_event": event_type,
                "status": "updated"
            }
            self.producer.publish_metrics(metric_message)
            
        except Exception as e:
            print(f"Database Error: {e}")
            self.producer.publish_to_dlq(event_data, f"Database processing failed: {str(e)}")