from datetime import datetime

from pydantic import BaseModel


class ParseRequest(BaseModel):
    name: str
    oem: str


class ParserArtifact(BaseModel):
    name: str
    shop_link: str
    oem: str
    price: float
    updated_at: datetime
