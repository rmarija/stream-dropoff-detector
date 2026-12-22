import logging
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

import redis
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

import config
from schemas import CriticalSceneDetected, parse_event


def process(cache, event):
    """Counts viewers who left per movie segment and returns an alert when there are enough."""
    if event.event_type != "VIEWING_ABANDONED":
        return None

    # Minute 43 belongs to segment 40-44
    from_minute = (
        event.payload.minute // config.SEGMENT_MINUTES * config.SEGMENT_MINUTES
    )
    segment = f"{event.title_id}:{from_minute}"
    timestamp = event.event_timestamp.timestamp()

    # Redis stores WHO left and WHEN. The same viewer is counted only once.
    left_key = f"left:{segment}"
    cache.zadd(left_key, {event.payload.viewer_id: timestamp})
    cache.zremrangebyscore(left_key, "-inf", timestamp - config.WINDOW_SECONDS)
    cache.expire(left_key, config.WINDOW_SECONDS)

    viewer_count = cache.zcard(left_key)
    if viewer_count < config.VIEWER_THRESHOLD:
        return None

    # Alert at most once per segment within the window (nx = only if not set yet)
    alerted_key = f"alerted:{segment}"
    cache.set(alerted_key, str(event.event_id), nx=True, ex=config.WINDOW_SECONDS)
    if cache.get(alerted_key) != str(event.event_id):
        return None

    return CriticalSceneDetected(
        # the same cause always gives the same id, so alerts cannot be duplicated either
        event_id=uuid5(NAMESPACE_URL, str(event.event_id)),
        event_timestamp=datetime.now(UTC),
        title_id=event.title_id,
        payload={
            "cause_event_id": event.event_id,
            "title": event.payload.title,
            "from_minute": from_minute,
            "to_minute": from_minute + config.SEGMENT_MINUTES - 1,
            "viewer_count": viewer_count,
        },
    )


def main():
    cache = redis.Redis.from_url(config.REDIS_URL, decode_responses=True)
    producer = Producer(
        {"bootstrap.servers": config.KAFKA_SERVER, "enable.idempotence": True}
    )
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_SERVER,
            "group.id": "dropoff-detector",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([config.TOPIC_VIEWINGS])
    logging.info("Detector is waiting for messages (Ctrl+C to stop)")

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                logging.error("Kafka error: %s", message.error())
                continue

            try:
                alert = process(cache, parse_event(message.value() or b""))
            except ValidationError:
                alert = None  # consumer.py sends invalid messages to the DLQ

            if alert:
                producer.produce(
                    config.TOPIC_CRITICAL_SCENES,
                    key=alert.title_id,
                    value=alert.model_dump_json(),
                )
                if producer.flush(10) > 0:
                    raise RuntimeError("Alert was not delivered")
                p = alert.payload
                logging.warning(
                    "CRITICAL SCENE: %s, minutes %s-%s, %s viewers left",
                    p.title,
                    p.from_minute,
                    p.to_minute,
                    p.viewer_count,
                )

            consumer.commit(message, asynchronous=False)
    except KeyboardInterrupt:
        logging.info("Stopping detector")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
