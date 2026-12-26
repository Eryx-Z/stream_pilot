"""Registration checks for application callbacks that run synchronously."""

from functools import partial
from inspect import isasyncgenfunction, iscoroutinefunction


def _declared_async(fn: object) -> bool:
    # Function proxies can expose a synthetic __code__ that inspect cannot read.
    code = getattr(fn, "__code__", None)
    if code is not None and type(getattr(code, "co_flags", None)) is not int:
        return False
    return iscoroutinefunction(fn) or isasyncgenfunction(fn)


def require_sync(callback: object, role: str) -> None:
    """Reject declared async callbacks without invoking application code."""
    # inspect recognizes partials of functions, but misses async callable objects.
    while isinstance(callback, partial):
        callback = callback.func
    if (
        not callable(callback)
        or _declared_async(callback)
        or _declared_async(type(callback).__call__)
    ):
        raise TypeError(f"expected a synchronous {role}")
