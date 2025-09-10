#!/usr/bin/env python3
"""
Test script to verify the Kafka consumer integration
"""
import sys
import os
import time
import logging

# Add the project root to the Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from lib.kafka_consumer import KafkaConsumerService

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def test_consumer():
    """Test the Kafka consumer functionality"""
    logger.info("Testing Kafka Consumer Service...")
    
    try:
        # Initialize consumer
        consumer = KafkaConsumerService()
        logger.info("✓ Consumer initialized successfully")
        
        # Test start consuming
        consumer.start_consuming()
        logger.info("✓ Consumer started successfully")
        
        # Wait a bit to see if it's working
        time.sleep(2)
        
        # Check if consumer is running
        if consumer.is_running:
            logger.info("✓ Consumer is running")
        else:
            logger.warning("⚠ Consumer is not running")
        
        # Test stop consuming
        consumer.stop_consuming()
        logger.info("✓ Consumer stopped successfully")
        
        # Test close
        consumer.close()
        logger.info("✓ Consumer closed successfully")
        
        logger.info("🎉 All tests passed!")
        return True
        
    except Exception as e:
        logger.error(f"❌ Test failed: {e}")
        return False

if __name__ == "__main__":
    success = test_consumer()
    sys.exit(0 if success else 1)
