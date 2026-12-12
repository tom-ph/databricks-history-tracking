"""Build repeatable collector events independently of the run that detected them."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any

from databricks_history_tracking.core.schema import COLLECTOR_EVENTS

DEFAULT_TRACKING_TAG = "history_tracking"


def event_record(
    *,
    event_type: str,
    object_name: str,
    run_id: str,
    detected_at: datetime,
    object_type: str = "TABLE",
    table_id: str | None = None,
    first_version: int | None = None,
    last_version: int | None = None,
    tag_value: str | None = None,
    tag_name: str = DEFAULT_TRACKING_TAG,
    message: str | None = None,
) -> tuple[Any, ...]:
    """Build one collector_events row with an ID stable across retries and renames.

    Gaps use inclusive bounds. For a regression, pass the observed head as
    first_version and the saved version as last_version. Tags on catalogs and
    schemas use the object's qualified name because they have no table ID.
    """
    if object_type not in {"CATALOG", "SCHEMA", "TABLE"}:
        raise ValueError(f"unknown object type: {object_type}")
    if object_type != "TABLE" and table_id is not None:
        raise ValueError("only a table can have a table_id")

    if event_type == "invalid_tag":
        identity = (event_type, object_type, table_id, None if table_id else object_name, tag_value)
        # Preserve event IDs already written for the original tag.
        if tag_name != DEFAULT_TRACKING_TAG:
            identity += (tag_name,)
    elif event_type in {"gap", "version_regression"}:
        if not table_id or first_version is None or last_version is None:
            raise ValueError(f"{event_type} requires a table_id and both versions")
        if first_version > last_version:
            raise ValueError("first_version must not exceed last_version")
        identity = (event_type, table_id, first_version, last_version)
    else:
        raise ValueError(f"unknown event type: {event_type}")

    payload = json.dumps(identity, separators=(",", ":")).encode("utf-8")
    return COLLECTOR_EVENTS.record(
        event_id=hashlib.sha256(payload).hexdigest(),
        event_type=event_type,
        table_id=table_id,
        object_type=object_type,
        object_name=object_name,
        first_version=first_version,
        last_version=last_version,
        tag_value=tag_value,
        message=message,
        detected_at=detected_at,
        run_id=run_id,
    )
