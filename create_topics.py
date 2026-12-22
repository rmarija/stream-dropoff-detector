import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

import config

topics = [
    NewTopic(config.TOPIC_VIEWINGS, num_partitions=3, replication_factor=1),
    NewTopic(config.TOPIC_CRITICAL_SCENES, num_partitions=1, replication_factor=1),
    NewTopic(config.TOPIC_DLQ, num_partitions=1, replication_factor=1),
]

admin = AdminClient({"bootstrap.servers": config.KAFKA_SERVER})

for name, result in admin.create_topics(topics).items():
    try:
        result.result()
        logging.info("Created topic %s", name)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        logging.info("Topic %s already exists", name)
