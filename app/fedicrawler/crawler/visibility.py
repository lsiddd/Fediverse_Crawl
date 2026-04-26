from typing import Any

AS_PUBLIC = "https://www.w3.org/ns/activitystreams#Public"
AS_PUBLIC_ALT = "Public"


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def _recipient_id(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        recipient = value.get("id") or value.get("href")
        return recipient if isinstance(recipient, str) else None
    return None


def classify(data: dict[str, Any]) -> str:
    """Return 'public', 'unlisted', or 'non_public'."""
    to = {_recipient_id(item) for item in _as_list(data.get("to"))}
    cc = {_recipient_id(item) for item in _as_list(data.get("cc"))}

    if AS_PUBLIC in to or AS_PUBLIC_ALT in to:
        return "public"
    if AS_PUBLIC in cc or AS_PUBLIC_ALT in cc:
        return "unlisted"
    return "non_public"
