class ApplyError(Exception):
    """The event is well-formed but can't be applied. Ingest rejects just this event."""


class ClientError(Exception):
    """A request the API refuses, with the HTTP status to answer with."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status, self.message = status, message
