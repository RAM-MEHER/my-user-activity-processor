# User Activity Processor (Event-Driven Microservice)

A robust, scalable backend microservice designed to process real-time user activity data using **Event-Driven Architecture (EDA)**. Built with Python, Apache Kafka, and PostgreSQL, containerized with Docker.

## 🚀 Features

* **Real-time Stream Processing:** Consumes raw user events from Apache Kafka.
* **Idempotency:** Ensures exactly-once processing using a dedicated deduplication table in PostgreSQL.
* **Data Aggregation:** Calculates daily active users (DAU) and event type distributions.
* **Fault Tolerance:** Implements a Dead Letter Queue (DLQ) for malformed messages to prevent consumer lag.
* **Containerization:** Fully orchestrated environment using Docker Compose.
* **Test Coverage:** Comprehensive Unit and Integration test suites.

## 🛠 Tech Stack

* **Language:** Python 3.9
* **Message Broker:** Apache Kafka (with Zookeeper)
* **Database:** PostgreSQL 14
* **Testing:** Pytest
* **Infrastructure:** Docker & Docker Compose

## 📂 Project Structure

```text
my-user-activity-processor/
├── src/
│   ├── config/
    |        ├── settings.py             # Configuration & Environment Variables
│   ├── consumer.py         # Kafka Consumer Logic
│   ├── producer.py         # Kafka Producer Logic
│   ├── processor.py        # Core Business Logic & Aggregation
│   ├── db_manager.py       # Database Interaction Layer
│   └── main.py             # Service Entry Point & Health Check
├── tests/
│   ├── unit/               # Isolated tests (Mocked DB/Kafka)
|   |       ├──test_processor.py
│   ├── integration/        # End-to-End tests (Real DB/Kafka)
|   |       ├──test_integration.py
├── docker-compose.yml      # Orchestration of all services
├── Dockerfile              # Microservice build definition
├── init.sql                # Database Schema Initialization
├── requirements.txt        # Python Dependencies
├── README.md               # Documentation
└── .env.example            # Environment Variable Template
```
## 🏗 Architecture

The system follows a decoupled microservice pattern:

1.  **Producer (Simulation):** Sends raw JSON events (e.g., `login`, `page_view`) to the `raw_user_activities` topic.
2.  **Consumer Service:** Listens to the topic, validates schema, and checks for duplicates.
3.  **Processor:**
    * If valid & new: Updates analytics tables in Postgres.
    * If invalid: Routes to `dlq_user_activities` topic.
4.  **Database:** Stores aggregated metrics (`daily_unique_users`, `daily_event_type_counts`) and processed IDs (`processed_events`).

## ⚙️ Setup & Installation

### Prerequisites
* Docker Desktop installed and running.

### 1. Installation
- Clone the repository and navigate to the project folder:

```bash

git clone <https://github.com/RAM-MEHER/my-user-activity-processor>
cd my-user-activity-processor
```

### 2. Start the Services
```bash
docker-compose up -d --build
```

Wait ~30 seconds for Kafka and Postgres to initialize.

### 3. Check Health
* Ensure the service is running and healthy:

```bash

curl http://localhost:8000/health
```
- Output: OK

### 4.  Running Tests
- The project includes a robust test suite running inside the container.

#### Run Unit Tests (Mocked DB/Kafka):

```bash

docker-compose exec user_activity_processor python -m pytest tests/unit 
```
#### Run Integration Tests (Real End-to-End flow):

```bash

docker-compose exec user_activity_processor python -m pytest tests/integration
```
### 5. Database Schema
- daily_unique_users: Tracks unique users per day.

- daily_event_type_counts: Tracks counts of specific actions (login, click, etc.).

- processed_events: Stores UUIDs of handled events to enforce idempotency.

### 6. Design Decisions
* Why Kafka? chosen for high-throughput buffering. It decouples the ingestion from processing, allowing the processor to scale independently.

- Idempotency Strategy: A dedicated Postgres table was chosen over Redis for simplicity and ACID consistency within the same transaction as the metrics update.

- Error Handling: A "Fail-Safe" approach. If the DB fails, the consumer pauses. If the data is bad, it goes to DLQ so the pipeline never blocks.

## API Documentation
```cmd
GET /health
```
- Returns the status of the service. Used by Docker Healthchecks and Load Balancers.

- - Response 200 OK: Service is healthy.

- - Response 503: Service is starting up or disconnected from Kafka/DB.