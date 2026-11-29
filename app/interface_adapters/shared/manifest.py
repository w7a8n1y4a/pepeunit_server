from pydantic import BaseModel, Field


class ManifestSearch(BaseModel):
    type: str
    execution_type: str
    name: str = Field(min_length=1)
    platforms: list[str]
    description: str
