from lib.kafka_consumer import KafkaConsumerService
import threading
import logging

logger = logging.getLogger(__name__)

# Global consumer service instance
consumer_service = None

def start_consumer():
    """Start the Kafka consumer service"""
    global consumer_service
    try:
        if consumer_service is None:
            consumer_service = KafkaConsumerService()
        
        if not consumer_service.is_running:
            consumer_service.start_consuming()
            return {"status": "success", "message": "Consumer started successfully"}
        else:
            return {"status": "warning", "message": "Consumer is already running"}
    except Exception as e:
        logger.error(f"Failed to start consumer: {e}")
        return {"status": "error", "message": f"Failed to start consumer: {str(e)}"}

def stop_consumer():
    """Stop the Kafka consumer service"""
    global consumer_service
    try:
        if consumer_service and consumer_service.is_running:
            consumer_service.stop_consuming()
            return {"status": "success", "message": "Consumer stopped successfully"}
        else:
            return {"status": "warning", "message": "Consumer is not running"}
    except Exception as e:
        logger.error(f"Failed to stop consumer: {e}")
        return {"status": "error", "message": f"Failed to stop consumer: {str(e)}"}

def close_consumer():
    """Close the Kafka consumer service"""
    global consumer_service
    try:
        if consumer_service:
            consumer_service.close()
            consumer_service = None
            logger.info("Consumer service closed")
    except Exception as e:
        logger.error(f"Failed to close consumer: {e}")

def get_consumer_status():
    """Get the current status of the consumer"""
    global consumer_service
    if consumer_service is None:
        return {"status": "not_initialized", "is_running": False}
    return {
        "status": "initialized", 
        "is_running": consumer_service.is_running,
        "thread_alive": consumer_service.thread.is_alive() if consumer_service.thread else False
    }
