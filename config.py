from

# Kafka configuration
KAFKA_CONFIG = {
    "bootstrap.servers": "broker1:9092,broker2:9093",  # Kafka brokers
    "group.id": "sensor-group",                       # Consumer group
    "auto.offset.reset": "earliest"                   # Start from earliest messages if no offset
}

# # Kafka topic
# TOPIC_NAME = "sensor-data"

# # Database configuration (example: PostgreSQL)
# DB_CONFIG = {
#     "host": "database",     # service name in docker-compose
#     "port": 5432,
#     "user": "postgres",
#     "password": "postgres",
#     "database": "sensordb"
# }
