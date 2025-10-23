from pydantic import BaseModel, Field
from typing import Dict, Any
from datetime import datetime
import uuid

class Event(BaseModel):
    topic: str
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4())) # Default ID unik
    timestamp: datetime = Field(default_factory=datetime.utcnow) # Default timestamp
    source: str
    payload: Dict[Any, Any]
