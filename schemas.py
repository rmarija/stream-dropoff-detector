# pravila kako dogadjaj mora da izgleda

from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter

Text = Annotated[str, Field(min_length=1)]


# 1) What the payload of each event type may contain
class StartedPayload(BaseModel):
    viewing_id: Text
    viewer_id: Text
    title: Text
    device: Text


class AbandonedPayload(BaseModel):
    viewing_id: Text
    viewer_id: Text
    title: Text
    minute: int = Field(ge=0, le=300)


class FinishedPayload(BaseModel):
    viewing_id: Text
    viewer_id: Text
    title: Text


class CriticalScenePayload(BaseModel):
    cause_event_id: UUID
    title: Text
    from_minute: int = Field(ge=0)
    to_minute: int = Field(ge=0)
    viewer_count: int = Field(ge=1)


# 2) Fields shared by every event
class BaseEvent(BaseModel):
    event_id: UUID
    event_timestamp: AwareDatetime
    title_id: Text


# 3) Event types
class ViewingStarted(BaseEvent):
    event_type: Literal["VIEWING_STARTED"] = "VIEWING_STARTED"
    payload: StartedPayload


class ViewingAbandoned(BaseEvent):
    event_type: Literal["VIEWING_ABANDONED"] = "VIEWING_ABANDONED"
    payload: AbandonedPayload


class ViewingFinished(BaseEvent):
    event_type: Literal["VIEWING_FINISHED"] = "VIEWING_FINISHED"
    payload: FinishedPayload


class CriticalSceneDetected(BaseEvent):
    event_type: Literal["CRITICAL_SCENE_DETECTED"] = "CRITICAL_SCENE_DETECTED"
    payload: CriticalScenePayload


# 4) Pydantic picks the right schema based on event_type
Event = Annotated[
    ViewingStarted | ViewingAbandoned | ViewingFinished | CriticalSceneDetected,
    Field(discriminator="event_type"),
]
_adapter = TypeAdapter(Event)


def parse_event(raw: bytes):
    """Returns a valid event or raises ValidationError."""
    return _adapter.validate_json(raw)
