from datetime import timedelta
from typing import Any, cast

import pytest
from faststream.rabbit import RabbitBroker
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.interfaces.database import DatabaseProbe
from app.application.interfaces.unit_of_work import UnitOfWork
from app.infrastructure.clock import SystemClock
from app.infrastructure.database.health import SqlAlchemyDatabaseProbe
from app.infrastructure.database.repositories.base import SqlAlchemyRepository
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.messaging.rabbitmq.broker import create_broker
from app.infrastructure.payment_gateway.client import GatewayClient, create_gateway_client
from tests.conftest import make_settings


def test_clock_is_timezone_aware() -> None:
    now = SystemClock().now()
    assert now.tzinfo is not None
    assert now.utcoffset() == timedelta(0)


def test_probe_satisfies_port() -> None:
    probe = SqlAlchemyDatabaseProbe(cast(Any, object()))
    assert isinstance(probe, DatabaseProbe)


def test_unit_of_work_satisfies_port_and_hides_inactive_session() -> None:
    unit_of_work = SqlAlchemyUnitOfWork(cast(Any, lambda: None))
    assert isinstance(unit_of_work, UnitOfWork)
    with pytest.raises(RuntimeError):
        _ = unit_of_work.session


def test_repository_requires_async_session() -> None:
    with pytest.raises(TypeError):
        SqlAlchemyRepository(cast(AsyncSession, object()))


def test_create_broker_does_not_include_a_connection() -> None:
    broker = create_broker("amqp://user:secret@127.0.0.1:1/unused")
    assert isinstance(broker, RabbitBroker)


async def test_gateway_client_repr_hides_token() -> None:
    client = create_gateway_client(make_settings())
    try:
        assert isinstance(client, GatewayClient)
        assert "test-gateway-token" not in repr(client)
        assert "127.0.0.1:8090" in repr(client)
    finally:
        await client.aclose()
