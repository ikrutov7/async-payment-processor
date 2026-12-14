from fastapi import Request

from app.api.v1.dependencies.container import get_app_state
from app.core.config import Settings


def get_app_settings(request: Request) -> Settings:
    return get_app_state(request).settings
