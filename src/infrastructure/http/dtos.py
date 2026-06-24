from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from domain.model import RuntimeMode
from application.status_managing.status_model import Status

class DeploymentInfoDTO(BaseModel):
    mode: RuntimeMode
    deployment_id: str
    entrypoint: str
    artifact_uri: str
    params: dict[str, Any]
    artifact_digest: str
    model_config = {"extra": "forbid"}

class StateUpdateDTO(BaseModel):
    deployment_id: str
    runtime_state: Status
    

