"""Home Assistant to Convex Testing bridge for new Google Keep items."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import datetime, timezone
from typing import Any

import aiohttp
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import Event, HomeAssistant, ServiceCall
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.storage import Store

from .const import (
    CONF_ENDPOINT,
    CONF_KEEP_ENTITY_ID,
    CONF_KEEP_LIST_ID,
    CONF_SECRET,
    DOMAIN,
    MAX_ATTEMPTS,
    REQUEST_TIMEOUT_SECONDS,
    SCAN_INTERVAL,
    SERVICE_RETRY_FAILED,
    STORE_KEY_PREFIX,
    STORE_VERSION,
)
from .core import (
    add_local_hint,
    delivery_is_enabled,
    due_ids,
    empty_store,
    expected_keep_unique_id,
    normalize_response,
    record_http_result,
    reconcile,
    reset_failed,
)

_LOGGER = logging.getLogger(__name__)
PLATFORMS = ["sensor"]


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


class KeepBridge:
    """Persistent at-least-once sender; Convex externalId provides dedupe."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self.hass = hass
        self.entry = entry
        self.secret = str(entry.data.get(CONF_SECRET, "")).strip()
        self.keep_entity_id = str(entry.data.get(CONF_KEEP_ENTITY_ID, "")).strip()
        self.keep_list_id = str(entry.data.get(CONF_KEEP_LIST_ID, "")).strip()
        self.endpoint = str(entry.data.get(CONF_ENDPOINT, "")).strip()
        # A per-list key supports multiple configured lists and preserves the
        # same queue across endpoint/credential reconfiguration.
        list_digest = hashlib.sha256(self.keep_list_id.encode()).hexdigest()[:16]
        self.store = Store(hass, STORE_VERSION, f"{STORE_KEY_PREFIX}.{list_digest}")
        self.data: dict[str, Any] = empty_store()
        self._lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._cancel_timer = None
        self._cancel_listener = None
        self._paused_for_auth = False
        self.runtime_error: str | None = None

    async def async_start(self) -> None:
        stored = await self.store.async_load()
        if isinstance(stored, dict) and stored.get("schema") == 1:
            self.data = stored
        else:
            self.data = empty_store()
        self._cancel_listener = self.hass.bus.async_listen("call_service", self._on_service_call)
        self._cancel_timer = async_track_time_interval(
            self.hass, self._async_tick, SCAN_INTERVAL
        )
        await self.async_reconcile()
        await self.async_drain()

    async def async_stop(self) -> None:
        if self._cancel_listener:
            self._cancel_listener()
        if self._cancel_timer:
            self._cancel_timer()
        await self.store.async_save(self.data)

    def _on_service_call(self, event: Event) -> None:
        event_data = event.data
        if event_data.get("domain") != "todo" or event_data.get("service") != "add_item":
            return
        service_data = event_data.get("service_data") or {}
        target_ids = service_data.get("entity_id")
        if isinstance(target_ids, str):
            target_ids = [target_ids]
        if not isinstance(target_ids, list) or self.keep_entity_id not in target_ids:
            return

        origin = getattr(event.origin, "value", event.origin)
        origin_text = str(origin).upper()
        if origin_text.endswith("LOCAL"):
            summary = service_data.get("item")
            if isinstance(summary, str):
                add_local_hint(self.data, summary, _now_ms())
                self.hass.async_create_task(self.store.async_save(self.data))
            return
        if origin_text.endswith("REMOTE"):
            # The event has a summary, not a Keep UID. Reconcile the todo
            # snapshot so a stable UID, rather than a list position, is queued.
            self.hass.async_create_task(self.async_reconcile_and_drain())

    async def _async_tick(self, _now: datetime) -> None:
        await self.async_reconcile_and_drain()

    async def async_reconcile_and_drain(self) -> None:
        await self.async_reconcile()
        await self.async_drain()

    async def async_reconcile(self) -> None:
        async with self._lock:
            if not self._entity_matches_expected_list():
                self.runtime_error = "keep_entity_mismatch"
                self.data["last_error"] = self.runtime_error
                await self.store.async_save(self.data)
                return
            try:
                response = await self.hass.services.async_call(
                    "todo",
                    "get_items",
                    {"status": ["needs_action", "completed"]},
                    target={"entity_id": self.keep_entity_id},
                    blocking=True,
                    return_response=True,
                )
                items = normalize_response(response, self.keep_entity_id)
            except Exception as err:  # noqa: BLE001 - sanitize all integration errors
                self.runtime_error = "todo_snapshot_unavailable"
                self.data["last_error"] = self.runtime_error
                _LOGGER.warning("Keep bridge could not read the configured todo list (%s)", type(err).__name__)
                await self.store.async_save(self.data)
                return

            reconcile(self.data, items, self.keep_list_id, _now_ms())
            self.runtime_error = None
            await self.store.async_save(self.data)

    def _entity_matches_expected_list(self) -> bool:
        registry = er.async_get(self.hass)
        entity = registry.async_get(self.keep_entity_id)
        return bool(
            entity
            and entity.unique_id == expected_keep_unique_id(self.keep_list_id)
        )

    async def async_drain(self) -> None:
        async with self._send_lock:
            if not delivery_is_enabled(
                self.secret,
                self.endpoint,
                paused_for_auth=self._paused_for_auth,
                source_ready=self.runtime_error is None,
            ):
                return
            session = async_get_clientsession(self.hass)
            timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS)
            for external_id in due_ids(self.data, _now_ms()):
                entry = self.data["queue"][external_id]
                try:
                    async with session.post(
                        self.endpoint,
                        json={
                            "externalId": entry["external_id"],
                            "rawText": entry["raw_text"],
                            "sourceUpdatedAt": entry["source_updated_at"],
                        },
                        headers={"Authorization": f"Bearer {self.secret}"},
                        timeout=timeout,
                        allow_redirects=False,
                    ) as response:
                        status_code = response.status
                except (aiohttp.ClientError, asyncio.TimeoutError) as err:
                    status_code = None
                    _LOGGER.warning("Keep bridge delivery had a network error (%s)", type(err).__name__)

                outcome = record_http_result(self.data, external_id, status_code, _now_ms(), MAX_ATTEMPTS)
                if outcome == "credential_error":
                    self._paused_for_auth = True
                    _LOGGER.error("Keep bridge paused because the Testing credential was rejected (HTTP %s)", status_code)
                elif outcome == "failed":
                    _LOGGER.error("Keep bridge retained an undelivered message after HTTP status %s", status_code)
                elif outcome == "retry_scheduled":
                    _LOGGER.warning("Keep bridge scheduled a bounded retry after HTTP status %s", status_code)

                await self.store.async_save(self.data)

    async def async_retry_failed(self) -> int:
        count = reset_failed(self.data, _now_ms())
        self._paused_for_auth = False
        await self.store.async_save(self.data)
        await self.async_drain()
        return count


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    bridge = KeepBridge(hass, entry)
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = bridge
    await bridge.async_start()
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    if not hass.services.has_service(DOMAIN, SERVICE_RETRY_FAILED):
        async def retry_failed(call: ServiceCall) -> None:
            for active_bridge in hass.data.get(DOMAIN, {}).values():
                await active_bridge.async_retry_failed()

        hass.services.async_register(DOMAIN, SERVICE_RETRY_FAILED, retry_failed)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    if not await hass.config_entries.async_unload_platforms(entry, PLATFORMS):
        return False
    bridge: KeepBridge = hass.data[DOMAIN].pop(entry.entry_id)
    await bridge.async_stop()
    if not hass.data[DOMAIN]:
        hass.data.pop(DOMAIN)
        hass.services.async_remove(DOMAIN, SERVICE_RETRY_FAILED)
    return True
