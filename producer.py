# glumi gledaoce i salje dogadjaje u Kafku, oko 10% poruka je namerno pokvareno

import json
import logging
import random
import time
from datetime import UTC, datetime
from uuid import uuid4

from confluent_kafka import Producer

import config
from schemas import ViewingAbandoned, ViewingFinished, ViewingStarted

# "bad_scene" is the minute when viewers often leave.
# The detector does not know about it and has to discover it.
MOVIES = {
    "movie-1": {"title": "North Harbor", "duration": 110, "bad_scene": 42},
    "movie-2": {"title": "The Last Station", "duration": 95, "bad_scene": None},
    "movie-3": {"title": "Summer on the River", "duration": 100, "bad_scene": None},
    "movie-4": {"title": "The Signal Tower", "duration": 130, "bad_scene": 72},
    "movie-10": {"title": "Quiet Room", "duration": 90, "bad_scene": None},
}
DEVICES = ["TV", "phone", "laptop"]

active_viewings = []


def build(event_class, title_id, **payload):
    return event_class(
        event_id=uuid4(),
        event_timestamp=datetime.now(UTC),
        title_id=title_id,
        payload={"title": MOVIES[title_id]["title"], **payload},
    )


def valid_event():
    # 1) Someone new starts a movie
    if not active_viewings or random.random() < 0.5:
        title_id = random.choice(list(MOVIES))
        viewing = {
            "viewing_id": f"viewing-{uuid4().hex[:8]}",
            "viewer_id": f"viewer-{random.randint(1, 500)}",
        }
        active_viewings.append((title_id, viewing))
        return build(ViewingStarted, title_id, **viewing, device=random.choice(DEVICES))

    # 2) Someone already watching either finishes the movie or gives up
    title_id, viewing = active_viewings.pop(random.randrange(len(active_viewings)))
    movie = MOVIES[title_id]
    abandon_chance = 0.7 if movie["bad_scene"] else 0.3

    if random.random() > abandon_chance:
        return build(ViewingFinished, title_id, **viewing)

    if movie["bad_scene"] and random.random() < 0.7:
        minute = movie["bad_scene"] + random.randint(-2, 2)
    else:
        minute = random.randint(1, movie["duration"] - 1)
    return build(ViewingAbandoned, title_id, **viewing, minute=minute)


def invalid_message(title_id):
    """Intentionally broken message, used to test the DLQ."""
    message = build(
        ViewingAbandoned,
        title_id,
        viewing_id="viewing-test",
        viewer_id="viewer-test",
        minute=10,
    ).model_dump(mode="json")

    defect = random.choice(
        ["bad_json", "missing_title_id", "unknown_type", "bad_minute"]
    )
    if defect == "bad_json":
        return '{"event_id": "123", '
    if defect == "missing_title_id":
        del message["title_id"]
    if defect == "unknown_type":
        message["event_type"] = "SOMETHING_UNKNOWN"
    if defect == "bad_minute":
        message["payload"]["minute"] = -5
    return json.dumps(message)


def delivery_report(error, message):
    """Kafka calls this when a message is stored or when sending fails."""
    if error:
        logging.error("Delivery failed: %s", error)
    else:
        logging.info(
            "Sent: key=%s partition=%s offset=%s",
            message.key().decode(),
            message.partition(),
            message.offset(),
        )


def main():
    producer = Producer(
        {"bootstrap.servers": config.KAFKA_SERVER, "enable.idempotence": True}
    )

    def send(title_id, value):
        # key = title_id, so all events of one movie go to the same partition
        producer.produce(
            config.TOPIC_VIEWINGS, key=title_id, value=value, callback=delivery_report
        )
        producer.poll(0)

    try:
        for _ in range(config.EVENT_COUNT):
            if random.random() < 0.10:
                title_id = random.choice(list(MOVIES))
                send(title_id, invalid_message(title_id))
            else:
                event = valid_event()
                send(event.title_id, event.model_dump_json())
                if random.random() < 0.05:  # same event again: duplicate test
                    send(event.title_id, event.model_dump_json())
            time.sleep(config.PAUSE_SECONDS)
    except KeyboardInterrupt:
        logging.info("Stopping producer")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
