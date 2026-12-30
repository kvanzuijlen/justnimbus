class JustNimbusError(Exception):
    """Base exception for JustNimbus errors."""


class InvalidClientID(JustNimbusError):
    """Raised when the cloud API rejects the provided client_id."""

    def __init__(self, client_id: str):
        super().__init__(f"{client_id!r} is an invalid client_id")
        self.client_id = client_id


class JustNimbusConnectionError(JustNimbusError):
    """Raised when connecting to or communicating with a JustNimbus device fails."""
