class TradovateError(Exception):
    """Base exception for all Tradovate API errors."""


class AuthenticationError(TradovateError):
    """Raised when authentication fails."""


class TokenExpiredError(AuthenticationError):
    """Raised when the access token has expired."""


class RateLimitError(TradovateError):
    """Raised when the API rate limit is exceeded."""


class OrderRejectedError(TradovateError):
    """Raised when an order is rejected by the exchange."""


class ConnectionError(TradovateError):
    """Raised when a WebSocket or HTTP connection fails."""


class ContractNotFoundError(TradovateError):
    """Raised when a contract lookup returns no results."""


class RiskLimitError(TradovateError):
    """Raised when a risk limit would be breached by an order."""
