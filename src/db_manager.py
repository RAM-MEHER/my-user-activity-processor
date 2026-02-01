import psycopg2
from config.settings import settings

class DBManager:
    def __init__(self):
        # Connect to the database using settings from our config file
        self.conn = psycopg2.connect(
            host=settings.DB_HOST,
            database=settings.DB_NAME,
            user=settings.DB_USER,
            password=settings.DB_PASSWORD,
            port=settings.DB_PORT
        )
        # Enable auto-commit so we don't have to manually commit every simple select
        self.conn.autocommit = True

    def get_cursor(self):
        return self.conn.cursor()

    # --- IDEMPOTENCY CHECK ---
    def check_processed_event(self, event_id):
        """Returns True if event_id already exists in the processed_events table."""
        with self.get_cursor() as cur:
            cur.execute("SELECT 1 FROM processed_events WHERE event_id = %s", (event_id,))
            return cur.fetchone() is not None

    def record_processed_event(self, event_id):
        """Saves the event_id so we don't process it again."""
        with self.get_cursor() as cur:
            cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,))

    # --- AGGREGATION UPDATES ---
    def increment_unique_users_count(self, date):
        """
        Updates the daily unique users count.
        Using 'ON CONFLICT' acts like an 'Upsert' (Update or Insert).
        """
        with self.get_cursor() as cur:
            sql = """
            INSERT INTO daily_unique_users (report_date, unique_users_count)
            VALUES (%s, 1)
            ON CONFLICT (report_date)
            DO UPDATE SET unique_users_count = daily_unique_users.unique_users_count + 1;
            """
            cur.execute(sql, (date,))

    def increment_event_type_count(self, date, event_type):
        """Updates the count for a specific event type (e.g., 'click', 'view') for a specific day."""
        with self.get_cursor() as cur:
            sql = """
            INSERT INTO daily_event_type_counts (report_date, event_type, event_count)
            VALUES (%s, %s, 1)
            ON CONFLICT (report_date, event_type)
            DO UPDATE SET event_count = daily_event_type_counts.event_count + 1;
            """
            cur.execute(sql, (date, event_type))