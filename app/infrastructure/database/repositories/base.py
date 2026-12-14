from sqlalchemy.ext.asyncio import AsyncSession


class SqlAlchemyRepository:
    """Base for repositories that borrow a session from a unit of work.

    A repository does not create an engine, does not commit, and does not
    publish messages.
    """

    def __init__(self, session: AsyncSession) -> None:
        if not isinstance(session, AsyncSession):
            raise TypeError("repository session must be an AsyncSession")
        self._session = session
