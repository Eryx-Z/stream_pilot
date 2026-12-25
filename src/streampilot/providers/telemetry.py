"""Provider error codes shared by inference clients."""


class ProviderError(Exception):
    """Typed, public failure. Never serialize vendor exception text."""

    def __init__(self, code: str):
        self.code = (
            code
            if code
            in {
                "MODEL_TIMEOUT",
                "RUN_TIMEOUT",
                "BUDGET_EXHAUSTED",
                "PROVIDER_ERROR",
                "PROFILE_MISMATCH",
                "REPLAY_MISMATCH",
                "RATE_LIMIT",
                "REQUEST_DENIED",
                "MODEL_MISMATCH",
                "MODEL_REFUSAL",
                "INCOMPLETE_RESPONSE",
                "OUTPUT_LIMIT",
                "PRICE_UNKNOWN",
                "USAGE_MISSING",
                "MODEL_UNAVAILABLE",
                "MODEL_CANCELLED",
            }
            else "PROVIDER_ERROR"
        )
        super().__init__(self.code)
