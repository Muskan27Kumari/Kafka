from fastapi import APIRouter, HTTPException
from app.services.consumer_service import start_consumer, stop_consumer, get_consumer_status
from datetime import datetime
import logging

logger = logging.getLogger(__name__)
router = APIRouter()

@router.get("/", response_model=dict)
def get_service_info():
    """Get consumer service information"""
    return {
        "service": "Kafka Consumer API",
        "version": "1.0.0",
        "description": "Simple FastAPI service for consuming events from Kafka",
        "endpoints": {
            "start_consumer": "POST /start",
            "stop_consumer": "POST /stop",
            "status": "GET /status",
            "health": "GET /health"
        }
    }

@router.post("/start", response_model=dict)
def start_consumer_api():
    """Start the Kafka consumer"""
    try:
        result = start_consumer()
        if result["status"] == "error":
            raise HTTPException(status_code=500, detail=result["message"])
        return result
    except Exception as e:
        logger.error(f"Error in start_consumer endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/stop", response_model=dict)
def stop_consumer_api():
    """Stop the Kafka consumer"""
    try:
        result = stop_consumer()
        if result["status"] == "error":
            raise HTTPException(status_code=500, detail=result["message"])
        return result
    except Exception as e:
        logger.error(f"Error in stop_consumer endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/status", response_model=dict)
def get_consumer_status_api():
    """Get the current status of the consumer"""
    try:
        result = get_consumer_status()
        return result
    except Exception as e:
        logger.error(f"Error in get_consumer_status endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/health", response_model=dict)
def health_check():
    """Health check endpoint"""
    try:
        # Check if consumer service is available
        kafka_connected = True
        try:
            get_consumer_status()
        except:
            kafka_connected = False
            
        return {
            "status": "healthy",
            "service": "Kafka Consumer API",
            "version": "1.0.0",
            "timestamp": datetime.now().isoformat(),
            "kafka_connected": kafka_connected
        }
    except Exception as e:
        logger.error(f"Error in health check: {e}")
        raise HTTPException(status_code=500, detail=str(e))
