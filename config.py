import logging
import os

from dotenv import load_dotenv

load_dotenv()

KAFKA_SERVER = os.environ["KAFKA_SERVER"]
TOPIC_VIEWINGS = os.environ["TOPIC_VIEWINGS"]
TOPIC_CRITICAL_SCENES = os.environ["TOPIC_CRITICAL_SCENES"]
TOPIC_DLQ = os.environ["TOPIC_DLQ"]
REDIS_URL = os.environ["REDIS_URL"]
DB_PATH = os.environ["DB_PATH"]
EVENT_COUNT = int(os.environ["EVENT_COUNT"])
PAUSE_SECONDS = float(os.environ["PAUSE_SECONDS"])
SEGMENT_MINUTES = int(os.environ["SEGMENT_MINUTES"])
VIEWER_THRESHOLD = int(os.environ["VIEWER_THRESHOLD"])
WINDOW_SECONDS = int(os.environ["WINDOW_SECONDS"])

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
