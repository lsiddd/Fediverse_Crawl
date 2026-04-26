from typing import Any

ACTOR_TYPES = {"Person", "Application", "Group", "Organization", "Service"}
OBJECT_TYPES = {"Note", "Article", "Page", "Image", "Video", "Audio", "Question", "Event"}
COLLECTION_TYPES = {"OrderedCollection", "Collection", "OrderedCollectionPage", "CollectionPage"}
ACTIVITY_TYPES = {"Create", "Announce", "Update", "Delete", "Undo", "Add", "Remove", "Like", "Follow"}


def object_type(data: dict[str, Any]) -> str:
    t = data.get("type", "")
    if t in ACTOR_TYPES:
        return "actor"
    if t in COLLECTION_TYPES:
        return "collection"
    if t in ACTIVITY_TYPES:
        return "activity"
    if t in OBJECT_TYPES:
        return "object"
    if t == "Tombstone":
        return "tombstone"
    return "unknown"


def unwrap_activity(data: dict[str, Any]) -> dict[str, Any] | str | None:
    """Return the inner object from an activity, or None if there isn't one."""
    obj = data.get("object")
    if isinstance(obj, (dict, str)):
        return obj
    return None
