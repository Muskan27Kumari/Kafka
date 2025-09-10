from kafka import KafkaProducer
from kafka.errors import KafkaError
import json
import os
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093").split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")

class KafkaProducerService:
    def __init__(self):
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
                retry_backoff_ms=100,
                request_timeout_ms=30000,
                api_version=(0, 10, 1)
            )
            logger.info(f"Kafka producer initialized with servers: {KAFKA_BOOTSTRAP_SERVERS}")
            # Auto-consumer init state
            self._consumer_initialized = False
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
            raise

    def _ensure_consumer_started(self):
        """Trigger consumer service to start when producer sends first message."""
        if self._consumer_initialized:
            return

        try:
            # Get consumer service URL from environment or use default
            consumer_url = os.getenv("CONSUMER_SERVICE_URL", "http://localhost:8001")
            
            # Send request to start consumer
            response = requests.post(f"{consumer_url}/start", timeout=5)
            
            if response.status_code == 200:
                self._consumer_initialized = True
                logger.info("Consumer service initialized successfully")
            else:
                logger.warning(f"Failed to initialize consumer: {response.status_code}")
                
        except requests.exceptions.RequestException as e:
            logger.warning(f"Could not connect to consumer service: {e}")
        except Exception as e:
            logger.error(f"Error initializing consumer: {e}")

    def send_message(self, message: dict):
        try:
            # Ensure consumer is started once, before first send
            self._ensure_consumer_started()

            future = self.producer.send(TOPIC, value=message)
            record_metadata = future.get(timeout=10)
            logger.info(f"Message sent successfully to topic {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")
            return {
                "status": "success", 
                "message": message,
                "topic": record_metadata.topic,
                "partition": record_metadata.partition,
                "offset": record_metadata.offset
            }
        except KafkaError as e:
            logger.error(f"Kafka error while sending message: {e}")
            return {"status": "error", "error": str(e)}
        except Exception as e:
            logger.error(f"Unexpected error while sending message: {e}")
            return {"status": "error", "error": str(e)}

    def close(self):
        if self.producer:
            self.producer.close()
            logger.info("Kafka producer closed")
