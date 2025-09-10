from fastapi import APIRouter, HTTPException
from app.services.producer_service import send_sensor_data
from datetime import datetime
import logging
import os

logger = logging.getLogger(__name__)
router = APIRouter()

@router.get("/", response_model=dict)
def get_service_info():
    """Get producer service information"""
    return {
        "service": "Kafka Producer API",
        "version": "1.0.0",
        "description": "Simple FastAPI service for sending sensor data to Kafka",
        "endpoints": {
            "send_data": "POST /send",
            "health": "GET /health"
        },
        "env": {
            "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
            "KAFKA_TOPIC": os.getenv("KAFKA_TOPIC"),
            "PRODUCER_PORT": os.getenv("PRODUCER_PORT")
        }
    }

@router.post("/send", response_model=dict)
def send_sensor_data_api(sensor_data: dict):
    """Send sensor data to Kafka"""
    try:
        result = send_sensor_data(sensor_data)
        if result.get("status") == "error":
            raise HTTPException(status_code=500, detail=result.get("error"))
        return result
    except Exception as e:
        logger.error(f"Error in send_sensor_data endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/health", response_model=dict)
def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "service": "Kafka Producer API",
        "version": "1.0.0",
        "timestamp": datetime.now().isoformat()
    }
