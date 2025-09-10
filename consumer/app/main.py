from fastapi import FastAPI
from app.routes import consumer_routes
from app.services.consumer_service import close_consumer, start_consumer
import logging
import uvicorn

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Kafka Consumer API",
    description="FastAPI service for consuming events from Kafka",
    version="1.0.0"
)

app.include_router(consumer_routes.router)

@app.on_event("startup")
async def startup_event():
    """Auto-start consumer when service starts"""
    logger.info("Starting consumer service...")
    try:
        result = start_consumer()
        if result["status"] == "success":
            logger.info("Consumer auto-started successfully on service startup")
        else:
            logger.warning(f"Failed to auto-start consumer: {result.get('message', 'Unknown error')}")
    except Exception as e:
        logger.error(f"Error during consumer auto-start: {e}")

@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on application shutdown"""
    logger.info("Shutting down consumer service...")
    close_consumer()

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
