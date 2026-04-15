import connexion
import yaml
import httpx
import os
import json
import logging
import logging.config
from datetime import datetime, timezone
from apscheduler.schedulers.background import BackgroundScheduler
from connexion.middleware import MiddlewarePosition
from starlette.middleware.cors import CORSMiddleware


# .\venv\Scripts\Activate.ps1


with open("/config/processing_config.yaml", "r") as file:
    app_config = yaml.safe_load(file.read())


with open("/config/processing_log_config.yaml", "r") as file:
    LOG_CONFIG = yaml.safe_load(file.read())
    logging.config.dictConfig(LOG_CONFIG)

logger = logging.getLogger('basicLogger')

http_client = httpx.Client(timeout=10.0)

def populate_stats():
    logger.info("Start periodic processing")
    filename = app_config['datastore']['filename']

    # Load current stats
    if os.path.isfile(filename):
        with open(filename, 'r') as file:
            stats = json.load(file)
    else:
        stats = {
            "num_laps": 0,
            "num_sectors": 0,
            "max_lap_speed": 0.00,
            "min_sector_time": 999.99,
            "last_updated": "2026-01-01T00:00:00.000Z"
        }

    # Define range for storage service call
    # IMPORTANT: We use the OLD timestamp until we are sure we got new data successfully
    start_ts = stats['last_updated']
    current_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    
    params = {
        "start_timestamp": start_ts,
        "end_timestamp": current_ts
    }

    lap_url = app_config["eventstores"]["lap_event"]["url"]
    sector_url = app_config["eventstores"]["sector_event"]["url"]

    try:
        lap_res = http_client.get(lap_url, params=params)
        sector_res = http_client.get(sector_url, params=params)

        # Only proceed if BOTH requests were successful (200 OK)
        if lap_res.status_code == 200 and sector_res.status_code == 200:
            new_laps = lap_res.json()
            new_sectors = sector_res.json()

            lap_count = len(new_laps)
            sector_count = len(new_sectors)

            # Update Laps
            highest_speed = stats['max_lap_speed']
            for lap in new_laps:
                if lap["max_speed_kph"] > highest_speed:
                    highest_speed = lap["max_speed_kph"]

            # Update Sectors
            fastest_sector_time = stats['min_sector_time']
            for sector in new_sectors:
                if sector["sector_time_seconds"] < fastest_sector_time:
                    fastest_sector_time = sector["sector_time_seconds"]

            # Update stats dict
            stats["num_laps"] += lap_count
            stats["max_lap_speed"] = highest_speed
            stats["num_sectors"] += sector_count
            stats["min_sector_time"] = fastest_sector_time
            
            # SUCCESS: Move the pointer forward
            stats["last_updated"] = current_ts

            # Save the file
            with open(filename, 'w') as file:
                json.dump(stats, file, indent=4)
            
            logger.info(f"Processed {lap_count} laps and {sector_count} sectors successfully.")
        
        else:
            # Failure: Don't update last_updated, so we try again next interval
            logger.error(f"Failed to fetch data: Lap status {lap_res.status_code}, Sector status {sector_res.status_code}")
            
    except Exception as e:
        logger.error(f"An error occurred while processing: {e}")

    logger.info("End periodic processing")


def get_stats():
    logger.info("Request for statistics started")
    filename = app_config['datastore']['filename']


    if os.path.isfile(filename):
        with open(filename, 'r') as file:
            stats = json.load(file)
    else:
        logger.error("data.json file not found")
        return {"message": "Statistics do not exist"}, 404
    

    logger.debug(f"data.json contents: {stats}")


    logger.info("Request for statistics completed")
    return stats, 200


def init_scheduler():
    sched = BackgroundScheduler(daemon=True)

    sched.add_job(populate_stats, 
        'interval', 
        seconds=app_config['scheduler']['interval'])
    
    sched.start()


def health_check():
    return "Service is running", 200


app = connexion.FlaskApp(__name__, specification_dir="")
if "CORS_ALLOW_ALL" in os.environ and os.environ["CORS_ALLOW_ALL"] == "yes":
    app.add_middleware(
        CORSMiddleware,
        position=MiddlewarePosition.BEFORE_EXCEPTION,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    logger.info("CORS is enabled")

app.add_api("openapi.yaml", 
            base_path="/processing", 
            strict_validation=True, 
            validate_responses=True)


if __name__ == "__main__":
    init_scheduler()
    app.run(host="0.0.0.0",port=8100)

