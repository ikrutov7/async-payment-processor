"""Domain layer.

Frameworks stop at this boundary. Modules here import the standard library
and other domain modules only.
"""

from app.domain.exceptions import DomainError

__all__ = ["DomainError"]
