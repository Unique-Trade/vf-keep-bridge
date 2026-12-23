"""Credential-safe queue status entity."""

from __future__ import annotations

from typing import Any

from homeassistant.components.sensor import SensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityDescription
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import KeepBridge
from .core import public_status
from .const import DOMAIN


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    bridge: KeepBridge = hass.data[DOMAIN][entry.entry_id]
    async_add_entities([KeepBridgeStatusSensor(bridge)])


class KeepBridgeStatusSensor(SensorEntity):
    _attr_has_entity_name = True
    _attr_name = "Delivery status"
    _attr_icon = "mdi:message-arrow-right"
    _attr_should_poll = True

    def __init__(self, bridge: KeepBridge) -> None:
        self.bridge = bridge
        self._attr_unique_id = f"{bridge.entry.entry_id}_status"

    @property
    def native_value(self) -> str:
        if self.bridge.runtime_error:
            return self.bridge.runtime_error
        if not self.bridge.secret:
            return "credential_missing"
        if self.bridge._paused_for_auth:
            return "credential_error"
        failed = public_status(self.bridge.data)["failed_count"]
        if failed:
            return "delivery_failed"
        if not self.bridge.data.get("baseline_complete"):
            return "waiting_for_baseline"
        if public_status(self.bridge.data)["queued_count"]:
            return "queued"
        return "ok"

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        return public_status(self.bridge.data)

    async def async_update(self) -> None:
        self.async_write_ha_state()
