import json
import logging

import database
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

import config
from schemas import parse_event


def on_assign(consumer, partitions):
    logging.info(
        "Assigned partitions: %s", [f"{p.topic}[{p.partition}]" for p in partitions]
    )


def send_to_dlq(producer, message, error):
    reasons = [
        f"{'.'.join(map(str, e['loc'])) or 'message'}: {e['msg']}"
        for e in error.errors()
    ]
    dlq_message = {
        "reasons": reasons,
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "original_message": (message.value() or b"").decode("utf-8", errors="replace"),
    }
    producer.produce(config.TOPIC_DLQ, key=message.key(), value=json.dumps(dlq_message))
    if producer.flush(10) > 0:
        raise RuntimeError("DLQ message was not delivered")
    logging.warning(
        "DLQ: partition=%s offset=%s reasons=%s",
        message.partition(),
        message.offset(),
        reasons,
    )


def main():
    connection = database.connect()
    dlq_producer = Producer({"bootstrap.servers": config.KAFKA_SERVER})
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_SERVER,
            "group.id": "database-writer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # we commit manually, only after saving
        }
    )
    consumer.subscribe(
        [config.TOPIC_VIEWINGS, config.TOPIC_CRITICAL_SCENES], on_assign=on_assign
    )
    logging.info("Consumer is waiting for messages (Ctrl+C to stop)")

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                logging.error("Kafka error: %s", message.error())
                continue

            try:
                event = parse_event(message.value() or b"")
            except ValidationError as error:
                send_to_dlq(dlq_producer, message, error)
            else:
                is_new = database.save(
                    connection, event, message.value().decode("utf-8")
                )
                logging.info(
                    "%s: %s %s partition=%s offset=%s",
                    "SAVED" if is_new else "DUPLICATE skipped",
                    event.event_type,
                    event.title_id,
                    message.partition(),
                    message.offset(),
                )

            consumer.commit(message, asynchronous=False)
    except KeyboardInterrupt:
        logging.info("Stopping consumer")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
