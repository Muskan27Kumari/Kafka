from fastapi import FastAPI
from app.routes import producer_routes
from app.services.producer_service import close_producer
import logging
import uvicorn
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Kafka Producer API",
    description="FastAPI service for sending events to Kafka",
    version="1.0.0"
)

app.include_router(producer_routes.router)

@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on application shutdown"""
    logger.info("Shutting down producer service...")
    close_producer()

if __name__ == "__main__":
    # Allow overriding port via env for flexibility
    port = int(os.getenv("PRODUCER_PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
