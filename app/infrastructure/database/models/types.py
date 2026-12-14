from enum import StrEnum

from sqlalchemy import CheckConstraint, Enum


def status_enum(enum_cls: type[StrEnum], *, name: str, length: int = 16) -> Enum:
    """Store enum values as VARCHAR. The CHECK constraint is declared separately."""
    return Enum(
        enum_cls,
        name=name,
        native_enum=False,
        create_constraint=False,
        length=length,
        values_callable=lambda items: [item.value for item in items],
    )


def in_check(column: str, values: tuple[str, ...], *, name: str) -> CheckConstraint:
    rendered = ", ".join(f"'{value}'" for value in values)
    return CheckConstraint(f"{column} IN ({rendered})", name=name)
