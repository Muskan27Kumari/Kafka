from kafka import KafkaConsumer
from kafka.errors import KafkaError
import json
import os
import logging
import threading
import time

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093").split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "sensor-group")
AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")

class KafkaConsumerService:
    def __init__(self):
        try:
            self.consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset=AUTO_OFFSET_RESET,
                enable_auto_commit=True,
                group_id=GROUP_ID,
                api_version=(0, 10, 1),
                consumer_timeout_ms=1000
            )
            self.is_running = False
            self.thread = None
            logger.info(f"Kafka consumer initialized with servers: {KAFKA_BOOTSTRAP_SERVERS}, topic: {TOPIC}, group: {GROUP_ID}")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            raise

    def consume_messages(self):
        self.is_running = True
        logger.info("Starting message consumption...")
        
        try:
            for message in self.consumer:
                if not self.is_running:
                    break
                    
                try:
                    logger.info(f"Consumed message: {message.value}")
                    # Here you can save to DB or process the message
                    self._process_message(message.value)
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    
        except KafkaError as e:
            logger.error(f"Kafka error during consumption: {e}")
        except Exception as e:
            logger.error(f"Unexpected error during consumption: {e}")
        finally:
            logger.info("Message consumption stopped")

    def _process_message(self, message_data):
        """Process the consumed message - override this method for custom processing"""
        # Example processing logic
        if isinstance(message_data, dict):
            sensor_id = message_data.get('sensor_id')
            temperature = message_data.get('temperature')
            logger.info(f"Processing sensor {sensor_id} with temperature {temperature}°C")
        else:
            logger.info(f"Processing message: {message_data}")

    def start_consuming(self):
        """Start consuming messages in a separate thread"""
        if not self.is_running:
            self.thread = threading.Thread(target=self.consume_messages)
            self.thread.daemon = True
            self.thread.start()
            logger.info("Consumer thread started")
        else:
            logger.warning("Consumer is already running")

    def stop_consuming(self):
        """Stop consuming messages"""
        self.is_running = False
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5)
        logger.info("Consumer stopped")

    def close(self):
        """Close the consumer"""
        self.stop_consuming()
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
