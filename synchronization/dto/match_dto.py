from pydantic import BaseModel
from typing import Optional

class MatchProcessDTO(BaseModel):
    institution_id: str
    nik: str
    match_type: str
