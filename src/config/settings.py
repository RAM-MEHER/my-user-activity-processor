import os
from dotenv import load_dotenv

# Load variables from .env file (if it exists - useful for local testing)
load_dotenv()

class Settings:
    # Kafka Config
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    RAW_EVENTS_TOPIC = os.getenv("RAW_EVENTS_TOPIC", "raw_user_activities")
    PROCESSED_METRICS_TOPIC = os.getenv("PROCESSED_METRICS_TOPIC", "processed_user_metrics")
    DLQ_TOPIC = os.getenv("DLQ_TOPIC", "dlq_user_activities")

    # Database Config
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_NAME = os.getenv("DB_NAME", "user_metrics_db")
    DB_USER = os.getenv("DB_USER", "user")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "password")
    DB_PORT = os.getenv("DB_PORT", "5432")

# Instantiate for easy import
settings = Settings()