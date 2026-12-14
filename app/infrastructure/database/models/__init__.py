"""ORM model registry.

Import each model module here so Alembic loads it onto ``Base.metadata``.
The foundation stage maps no tables yet.
"""

from app.infrastructure.database.base import Base

__all__ = ["Base"]
