"""Shape checks for decoded JSON shared by the protocol adapters."""

from typing import Any


Dynamic = dict[str, Any]


def as_object(value: object) -> Dynamic:
    """Return a JSON object, or an empty dict when the value has another shape."""
    return value if isinstance(value, dict) else {}


def as_string(value: object) -> str | None:
    """Return a JSON string as-is without coercing other value types."""
    return value if isinstance(value, str) else None


def as_bool(value: object) -> bool | None:
    """Return a JSON boolean without coercing other value types."""
    return value if isinstance(value, bool) else None
