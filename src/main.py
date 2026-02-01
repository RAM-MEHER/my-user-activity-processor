import time
from consumer import UserActivityConsumer
from processor import EventProcessor
from producer import MetricsProducer
from db_manager import DBManager
from config.settings import settings
# Import Flask for the Health Check
from http.server import HTTPServer, BaseHTTPRequestHandler
import threading

# --- Health Check Server (Simple HTTP Listener) ---
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/health':
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")
        else:
            self.send_response(404)
            self.end_headers()

def run_health_server():
    server = HTTPServer(('0.0.0.0', 8000), HealthHandler)
    server.serve_forever()

# --- Main Application Logic ---
def main():
    print("Starting User Activity Processor Service...")

    # Start Health Check in a background thread
    health_thread = threading.Thread(target=run_health_server, daemon=True)
    health_thread.start()

    # Wait for Kafka/DB to be ready (simplistic approach)
    time.sleep(10) 

    try:
        # Initialize Components
        db_manager = DBManager()
        metrics_producer = MetricsProducer()
        processor = EventProcessor(db_manager, metrics_producer)
        consumer = UserActivityConsumer(processor)

        # Start the Consumption Loop
        consumer.start_consuming()
        
    except Exception as e:
        print(f"Critical Error in Main: {e}")
        time.sleep(5) # Prevent rapid crash loops

if __name__ == "__main__":
    main()