"""Pure queue and snapshot logic for the Keep to HTTPS inbox bridge."""

from __future__ import annotations

from copy import deepcopy
from typing import Any
from urllib.parse import urlsplit


def is_valid_https_endpoint(value: str) -> bool:
    """Accept only HTTPS URLs without embedded credentials or query secrets."""
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    try:
        parsed = urlsplit(value)
        # Accessing port also validates malformed port numbers.
        _ = parsed.port
    except ValueError:
        return False
    return bool(
        parsed.scheme.lower() == "https"
        and parsed.hostname
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
    )


def expected_keep_unique_id(list_id: str) -> str:
    """Build the Google Keep Sync registry ID from configured list identity."""
    return f"google_keep_sync.list.{list_id}"


def delivery_is_enabled(
    secret: str, endpoint: str, *, paused_for_auth: bool, source_ready: bool
) -> bool:
    """Keep delivery closed without credential, safe endpoint, or valid source."""
    return bool(
        isinstance(secret, str)
        and secret.strip()
        and is_valid_https_endpoint(endpoint)
        and not paused_for_auth
        and source_ready
    )


def empty_store() -> dict[str, Any]:
    return {
        "schema": 1,
        "baseline_complete": False,
        "seen_uids": [],
        "queue": {},
        "local_add_hints": [],
        "last_scan_ms": None,
        "last_delivery_ms": None,
        "last_error": None,
    }


def normalize_response(response: Any, entity_id: str) -> list[dict[str, Any]]:
    """Return valid todo items from HA's todo.get_items response."""
    if not isinstance(response, dict):
        raise ValueError("Todo response is not a mapping")
    entity_result = response.get(entity_id)
    if not isinstance(entity_result, dict) or not isinstance(
        entity_result.get("items"), list
    ):
        raise ValueError("Todo response has no items list for the configured entity")

    items: list[dict[str, Any]] = []
    for raw_item in entity_result["items"]:
        if not isinstance(raw_item, dict):
            continue
        uid = raw_item.get("uid")
        summary = raw_item.get("summary")
        status = raw_item.get("status")
        if not isinstance(uid, str) or not uid.strip():
            continue
        if not isinstance(summary, str):
            continue
        if status not in {"needs_action", "completed"}:
            continue
        items.append({"uid": uid.strip(), "summary": summary, "status": status})
    return items


def add_local_hint(store: dict[str, Any], summary: str, now_ms: int) -> None:
    """Record a local todo.add_item so polling does not forward it as remote."""
    normalized = summary.strip()
    if not normalized:
        return
    hints = store.setdefault("local_add_hints", [])
    hints.append({"summary": normalized, "at_ms": now_ms})
    # Do not let stale, unmatched hints grow without bound.
    del hints[:-100]


def reconcile(
    store: dict[str, Any], items: list[dict[str, Any]], list_id: str, now_ms: int
) -> list[str]:
    """Baseline once, then queue newly observed active UIDs exactly once.

    Periodic reconciliation catches a missing REMOTE call_service event. A
    local add hint suppresses a single matching item; uncertain matches remain
    unforwarded and visible as an integration error rather than risking a false
    freezer inbox message.
    """
    observed = {item["uid"]: item for item in items}
    if not store.get("baseline_complete"):
        store["seen_uids"] = sorted(observed)
        store["baseline_complete"] = True
        store["last_scan_ms"] = now_ms
        return []

    seen = set(store.get("seen_uids", []))
    new_active = [
        item
        for uid, item in observed.items()
        if uid not in seen and item["status"] == "needs_action"
    ]
    hints = [
        hint
        for hint in store.setdefault("local_add_hints", [])
        if isinstance(hint, dict)
        and isinstance(hint.get("summary"), str)
        and isinstance(hint.get("at_ms"), int)
        and 0 <= now_ms - hint["at_ms"] <= 10 * 60 * 1000
    ]
    store["local_add_hints"] = hints
    hint_counts: dict[str, int] = {}
    for hint in hints:
        summary = hint["summary"]
        hint_counts[summary] = hint_counts.get(summary, 0) + 1

    queued: list[str] = []
    queue = store.setdefault("queue", {})
    for item in new_active:
        external_id = f"keep:{list_id}:{item['uid']}"
        if external_id in queue:
            continue
        text = item["summary"].strip()
        if not text:
            # Keep it seen and reportable, but never send an invalid empty item.
            queue[external_id] = _entry(external_id, item["uid"], text, now_ms)
            queue[external_id].update(status="failed", last_error="empty_text")
            continue
        if len(text) > 1000:
            queue[external_id] = _entry(external_id, item["uid"], text, now_ms)
            queue[external_id].update(status="failed", last_error="text_too_long")
            continue
        if len(external_id) > 200:
            queue[external_id] = _entry(external_id, item["uid"], text, now_ms)
            queue[external_id].update(status="failed", last_error="external_id_too_long")
            continue
        if hint_counts.get(text, 0):
            hint_counts[text] -= 1
            continue
        queue[external_id] = _entry(external_id, item["uid"], text, now_ms)
        queued.append(external_id)

    # Consume matched hints only. Unmatched hints are retained for the next scan.
    remaining: list[str] = []
    for hint in hints:
        summary = hint["summary"]
        if hint_counts.get(summary, 0):
            hint_counts[summary] -= 1
            remaining.append(hint)
    store["local_add_hints"] = remaining
    store["seen_uids"] = sorted(seen | set(observed))
    store["last_scan_ms"] = now_ms
    return queued


def _entry(external_id: str, uid: str, text: str, now_ms: int) -> dict[str, Any]:
    return {
        "external_id": external_id,
        "uid": uid,
        "raw_text": text,
        "source_updated_at": now_ms,
        "attempts": 0,
        "next_attempt_ms": now_ms,
        "status": "queued",
        "last_error": None,
    }


def request_body(entry: dict[str, Any]) -> dict[str, Any]:
    """Build the exact immutable body for every delivery retry."""
    return {
        "externalId": entry["external_id"],
        "rawText": entry["raw_text"],
        "sourceUpdatedAt": entry["source_updated_at"],
    }


def due_ids(store: dict[str, Any], now_ms: int) -> list[str]:
    return sorted(
        external_id
        for external_id, entry in store.get("queue", {}).items()
        if entry.get("status") == "queued"
        and int(entry.get("next_attempt_ms", 0)) <= now_ms
    )


def retry_delay_seconds(attempt_number: int) -> int:
    """Bounded exponential backoff; attempt_number starts at one."""
    return min(5 * (2 ** max(0, attempt_number - 1)), 300)


def record_http_result(
    store: dict[str, Any],
    external_id: str,
    status_code: int | None,
    now_ms: int,
    max_attempts: int = 5,
) -> str:
    """Record one HTTP result; only 202 is delivery success."""
    entry = store["queue"][external_id]
    if status_code == 202:
        entry.update(status="delivered", delivered_at_ms=now_ms, last_error=None)
        entry.pop("raw_text", None)
        store["last_delivery_ms"] = now_ms
        store["last_error"] = None
        return "delivered"

    if status_code in {401, 403}:
        # A credential/configuration problem pauses without consuming retries.
        entry.update(last_error=f"http_{status_code}")
        store["last_error"] = f"http_{status_code}"
        return "credential_error"

    attempt = int(entry.get("attempts", 0)) + 1
    entry["attempts"] = attempt
    retryable = status_code is None or status_code in {408, 425, 429} or status_code >= 500
    if retryable and attempt < max_attempts:
        delay = retry_delay_seconds(attempt)
        entry.update(
            status="queued",
            next_attempt_ms=now_ms + delay * 1000,
            last_error=(f"http_{status_code}" if status_code is not None else "network_error"),
        )
        store["last_error"] = entry["last_error"]
        return "retry_scheduled"

    entry.update(
        status="failed",
        last_error=(f"http_{status_code}" if status_code is not None else "network_error"),
    )
    store["last_error"] = entry["last_error"]
    return "failed"


def reset_failed(store: dict[str, Any], now_ms: int) -> int:
    """Allow an operator to retry terminal failures without changing payload."""
    changed = 0
    for entry in store.get("queue", {}).values():
        if entry.get("status") == "failed":
            entry.update(status="queued", attempts=0, next_attempt_ms=now_ms, last_error=None)
            changed += 1
    return changed


def public_status(store: dict[str, Any]) -> dict[str, Any]:
    """Return counts and safe diagnostics; never return credentials or text."""
    counts = {"queued": 0, "delivered": 0, "failed": 0}
    for entry in store.get("queue", {}).values():
        status = entry.get("status")
        if status in counts:
            counts[status] += 1
    return {
        "baseline_complete": bool(store.get("baseline_complete")),
        "seen_uid_count": len(store.get("seen_uids", [])),
        **{f"{name}_count": count for name, count in counts.items()},
        "last_scan_ms": store.get("last_scan_ms"),
        "last_delivery_ms": store.get("last_delivery_ms"),
        "last_error": store.get("last_error"),
    }


def clone_store(store: dict[str, Any]) -> dict[str, Any]:
    """Copy a Store before mutations in tests or async state updates."""
    return deepcopy(store)
