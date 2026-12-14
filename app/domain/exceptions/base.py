class DomainError(Exception):
    """Expected business failure.

    ``code`` is stable for clients. The API layer chooses the HTTP status.
    """

    code: str = "domain_error"

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(message)
