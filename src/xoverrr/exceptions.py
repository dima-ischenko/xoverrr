class DQCheckException(Exception):
    """Base exception for data-quality check errors."""

    pass


def format_exception_message(exc: BaseException) -> str:
    """Return a persistable exception message, falling back to the type name."""
    message = str(exc).strip()
    return message or type(exc).__name__


class MetadataError(DQCheckException):
    """Raised when metadata cannot be read or interpreted."""

    pass


class QueryExecutionError(DQCheckException):
    """Raised when a query fails to execute."""

    pass
