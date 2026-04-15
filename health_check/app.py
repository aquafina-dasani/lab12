import connexion
import yaml
import httpx
import os
import json
import logging
import logging.config
from datetime import datetime, timezone
from apscheduler.schedulers.background import BackgroundScheduler
from starlette.middleware.cors import CORSMiddleware
from connexion.middleware import MiddlewarePosition

# 1. Load Configurations
# Inside health_check/app.py

# Ensure you are loading the correct specific config file
with open("/config/health_check_config.yaml", "r") as file:
    app_config = yaml.safe_load(file.read())

with open("/config/health_check_log_config.yaml", "r") as file:
    log_config = yaml.safe_load(file.read())
    logging.config.dictConfig(log_config)

logger = logging.getLogger('basicLogger')

def poll_services():
    """Background task that polls services and writes to JSON."""
    logger.info("Starting health check polling cycle")
    
    status_data = {}
    timeout_val = app_config['scheduler']['timeout']
    
    # Check each service defined in config
    for service_name, url in app_config['services'].items():
        try:
            # Attempt to reach the service
            res = httpx.get(url, timeout=timeout_val)
            if res.status_code == 200:
                status_data[service_name] = "Up"
            else:
                status_data[service_name] = "Down"
        except httpx.RequestError:
            # If connection fails or times out, mark as Down
            status_data[service_name] = "Down"

    # Add the current timestamp
    current_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    status_data["last_updated"] = current_ts

    # Save to the JSON datastore
    filename = app_config['datastore']['filename']
    
    # Ensure the directory exists before saving
    os.makedirs(os.path.dirname(filename), exist_ok=True)
    
    with open(filename, 'w') as file:
        json.dump(status_data, file, indent=4)
        
    logger.info("Successfully recorded health statuses to datastore")

def get_status():
    """API Endpoint to read and return the JSON file."""
    logger.info("Health status retrieved through the API")
    filename = app_config['datastore']['filename']
    
    if os.path.isfile(filename):
        with open(filename, 'r') as file:
            stats = json.load(file)
            return stats, 200
    else:
        logger.error("Health datastore file not found")
        return {"message": "Statuses not available yet"}, 404

def init_scheduler():
    """Sets up the repeating background task."""
    sched = BackgroundScheduler(daemon=True)
    sched.add_job(poll_services, 'interval', seconds=app_config['scheduler']['interval'])
    sched.start()

# Setup Connexion App
app = connexion.FlaskApp(__name__, specification_dir="")

# Add CORS so the React Dashboard can talk to this API
app.add_middleware(
    CORSMiddleware,
    position=MiddlewarePosition.BEFORE_EXCEPTION,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_api("openapi.yaml", strict_validation=True, validate_responses=True)

if __name__ == "__main__":
    init_scheduler()
    app.run(host="0.0.0.0", port=8120)