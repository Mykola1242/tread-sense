from datetime import datetime
from pydantic import BaseModel, field_validator
from typing import Dict, Any

class GpsData(BaseModel):
    latitude: float
    longitude: float

class Header(BaseModel):
    device_id: str
    type: str
    location: GpsData

class AgentData(BaseModel):
    header: Header
    payload: Dict[str, Any]
    timestamp: datetime

    @field_validator("timestamp", mode="before")
    @classmethod
    def parse_timestamp(cls, value):
        if isinstance(value, datetime): return value
        return datetime.fromisoformat(value)