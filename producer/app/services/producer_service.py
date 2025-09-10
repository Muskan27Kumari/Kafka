from lib.kafka_producer import KafkaProducerService
import logging

logger = logging.getLogger(__name__)

# Global producer service instance
producer_service = None

def get_producer_service():
    global producer_service
    if producer_service is None:
        producer_service = KafkaProducerService()
    return producer_service

def send_sensor_data(sensor_data: dict) -> dict:
    """Send sensor data to Kafka"""
    try:
        result = get_producer_service().send_message(sensor_data)
        return result
    except Exception as e:
        logger.error(f"Error sending sensor data: {e}")
        return {"status": "error", "error": str(e)}

def close_producer():
    """Close the producer service"""
    global producer_service
    if producer_service:
        producer_service.close()
        producer_service = None
