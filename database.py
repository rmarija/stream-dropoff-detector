import sqlite3

import config

TABLES = """
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT PRIMARY KEY,
    event_type      TEXT NOT NULL,
    title_id        TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    payload         TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS critical_scenes (
    event_id        TEXT PRIMARY KEY,
    event_type      TEXT NOT NULL,
    title_id        TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    cause_event_id  TEXT NOT NULL,
    payload         TEXT NOT NULL
);
"""


def connect():
    connection = sqlite3.connect(config.DB_PATH, timeout=30)
    connection.executescript(TABLES)
    return connection


def save(connection, event, raw_json):
    """Returns True if the event was saved, False if it already exists."""
    common = (
        str(event.event_id),
        event.event_type,
        event.title_id,
        event.event_timestamp.isoformat(),
    )
    with connection:  # transaction
        if event.event_type == "CRITICAL_SCENE_DETECTED":
            cursor = connection.execute(
                "INSERT INTO critical_scenes VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(event_id) DO NOTHING",
                (*common, str(event.payload.cause_event_id), raw_json),
            )
        else:
            cursor = connection.execute(
                "INSERT INTO events VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(event_id) DO NOTHING",
                (*common, raw_json),
            )
    return cursor.rowcount == 1
