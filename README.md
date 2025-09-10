# Kafka Producer-Consumer Application

A complete Kafka application with FastAPI-based producer and consumer services.

## Architecture

- **Producer Service**: FastAPI service that sends user events to Kafka
- **Consumer Service**: FastAPI service that consumes and processes user events from Kafka
- **Kafka Cluster**: 2-broker Kafka cluster for high availability and fault tolerance
  - **Kafka-1**: Primary broker (port 9092)
  - **Kafka-2**: Secondary broker (port 9093)
- **Zookeeper**: Coordination service for Kafka
- **Kafka UI**: Web interface for monitoring Kafka cluster

## Project Structure

```
KAFKA/
├── consumer/
│   ├── app/
│   │   ├── routes/          # API routes
│   │   ├── services/        # Business logic
│   │   └── main.py         # FastAPI application
│   ├── lib/                # Shared utilities
│   ├── venv/               # Python virtual environment
│   ├── .env                # Environment variables
│   ├── requirements.txt    # Python dependencies
│   └── Dockerfile          # Docker configuration
├── producer/
│   ├── app/
│   │   ├── routes/          # API routes
│   │   ├── services/        # Business logic
│   │   └── main.py         # FastAPI application
│   ├── lib/                # Shared utilities
│   ├── .env                # Environment variables
│   ├── requirements.txt    # Python dependencies
│   └── Dockerfile          # Docker configuration
└── docker-compose.yml      # Docker orchestration
```

## Features

### Producer Service
- Send single user events to Kafka
- Send batch events to Kafka
- Support for multiple event types:
  - `user_created`
  - `user_updated`
  - `user_deleted`
  - `user_login`
  - `user_logout`

### Consumer Service
- Consume user events from Kafka
- Process events with dedicated handlers
- Automatic event routing based on event type
- Background message processing

## Quick Start

### Using Docker Compose (Recommended)

1. **Start all services:**
   ```bash
   docker-compose up -d
   ```

2. **Check service status:**
   ```bash
   docker-compose ps
   ```

3. **View logs:**
   ```bash
   docker-compose logs -f producer
   docker-compose logs -f consumer
   ```

### Manual Setup

1. **Install dependencies:**
   ```bash
   # Producer
   cd producer
   pip install -r requirements.txt
   
   # Consumer
   cd ../consumer
   pip install -r requirements.txt
   ```

2. **Start Kafka cluster and Zookeeper:**
   ```bash
   docker-compose up -d zookeeper kafka-1 kafka-2
   ```

3. **Start Producer:**
   ```bash
   cd producer
   python -m app.main
   ```

4. **Start Consumer:**
   ```bash
   cd consumer
   python -m app.main
   ```

## API Endpoints

### Producer Service (Port 8000)

- `GET /` - Service information
- `POST /events/send` - Send single event
- `POST /events/send-batch` - Send multiple events
- `GET /events/health` - Health check

### Consumer Service (Port 8001)

- `GET /` - Service information
- `POST /consumer/start` - Start consumer
- `POST /consumer/stop` - Stop consumer
- `GET /consumer/status` - Consumer status
- `GET /consumer/health` - Health check

## Usage Examples

### Send a User Created Event

```bash
curl -X POST "http://localhost:8000/events/send" \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "user_created",
    "user_id": "user123",
    "data": {
      "email": "user@example.com",
      "name": "John Doe"
    }
  }'
```

### Send Batch Events

```bash
curl -X POST "http://localhost:8000/events/send-batch" \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      {
        "event_type": "user_created",
        "user_id": "user123",
        "data": {"email": "user@example.com"}
      },
      {
        "event_type": "user_login",
        "user_id": "user123",
        "data": {"ip_address": "192.168.1.1"}
      }
    ]
  }'
```

### Check Consumer Status

```bash
curl "http://localhost:8001/consumer/status"
```

## Monitoring

- **Kafka UI**: http://localhost:8080
- **Producer API Docs**: http://localhost:8000/docs
- **Consumer API Docs**: http://localhost:8001/docs

## Environment Variables

### Producer
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker addresses (localhost:9092,localhost:9093)
- `KAFKA_TOPIC`: Topic name for events
- `PRODUCER_PORT`: Port for the producer service

### Consumer
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker addresses (localhost:9092,localhost:9093)
- `KAFKA_TOPIC`: Topic name for events
- `KAFKA_GROUP_ID`: Consumer group ID
- `KAFKA_AUTO_OFFSET_RESET`: Offset reset strategy
- `CONSUMER_PORT`: Port for the consumer service

## Development

### Adding New Event Types

1. Add new event type to `EventType` enum in `lib/models.py`
2. Create handler function in `app/services/event_handlers.py`
3. Update the `get_handler_for_event_type` method

### Adding New Handlers

1. Create handler function in `app/services/event_handlers.py`
2. Register handler in the consumer service startup

## Troubleshooting

### Common Issues

1. **Kafka connection failed**: Ensure Kafka and Zookeeper are running
2. **Consumer not processing messages**: Check consumer status and logs
3. **Port conflicts**: Modify ports in docker-compose.yml or .env files

### Logs

```bash
# View all logs
docker-compose logs

# View specific service logs
docker-compose logs producer
docker-compose logs consumer
docker-compose logs kafka
```

## License

MIT License
