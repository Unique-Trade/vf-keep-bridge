"""Configuration flow for a generic Google Keep to HTTPS inbox bridge."""

from __future__ import annotations

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.data_entry_flow import FlowResult
from homeassistant.helpers.selector import selector

from .const import (
    CONF_ENDPOINT,
    CONF_KEEP_ENTITY_ID,
    CONF_KEEP_LIST_ID,
    CONF_SECRET,
    DOMAIN,
)
from .core import is_valid_https_endpoint


class KeepToHttpsBridgeConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    VERSION = 1

    async def async_step_user(self, user_input: dict | None = None) -> FlowResult:
        if user_input is not None:
            entity_id = str(user_input.get(CONF_KEEP_ENTITY_ID, "")).strip()
            list_id = str(user_input.get(CONF_KEEP_LIST_ID, "")).strip()
            endpoint = str(user_input.get(CONF_ENDPOINT, "")).strip()
            secret = str(user_input.get(CONF_SECRET, "")).strip()
            errors: dict[str, str] = {}
            if not entity_id:
                errors[CONF_KEEP_ENTITY_ID] = "required"
            if not list_id:
                errors[CONF_KEEP_LIST_ID] = "required"
            if not is_valid_https_endpoint(endpoint):
                errors[CONF_ENDPOINT] = "invalid_endpoint"
            if errors:
                return self.async_show_form(
                    step_id="user", data_schema=self._schema(), errors=errors
                )

            # One config entry per source list. The generated unique ID is
            # generic and stable; it contains the configured list ID only.
            await self.async_set_unique_id(f"keep:{list_id}")
            self._abort_if_unique_id_configured()
            return self.async_create_entry(
                title="Keep to HTTPS inbox",
                data={
                    CONF_KEEP_ENTITY_ID: entity_id,
                    CONF_KEEP_LIST_ID: list_id,
                    CONF_ENDPOINT: endpoint,
                    CONF_SECRET: secret,
                },
            )
        return self.async_show_form(step_id="user", data_schema=self._schema())

    async def async_step_reconfigure(self, user_input: dict | None = None) -> FlowResult:
        entry = self._get_reconfigure_entry()
        if user_input is not None:
            entity_id = str(user_input.get(CONF_KEEP_ENTITY_ID, "")).strip()
            list_id = str(user_input.get(CONF_KEEP_LIST_ID, "")).strip()
            endpoint = str(user_input.get(CONF_ENDPOINT, "")).strip()
            secret = str(user_input.get(CONF_SECRET, "")).strip()
            errors: dict[str, str] = {}
            if not entity_id:
                errors[CONF_KEEP_ENTITY_ID] = "required"
            if list_id != entry.data.get(CONF_KEEP_LIST_ID):
                errors[CONF_KEEP_LIST_ID] = "list_id_immutable"
            if not is_valid_https_endpoint(endpoint):
                errors[CONF_ENDPOINT] = "invalid_endpoint"
            if errors:
                return self.async_show_form(
                    step_id="reconfigure", data_schema=self._schema(), errors=errors
                )
            return self.async_update_reload_and_abort(
                entry,
                data_updates={
                    CONF_KEEP_ENTITY_ID: entity_id,
                    CONF_ENDPOINT: endpoint,
                    CONF_SECRET: secret,
                },
            )
        return self.async_show_form(
            step_id="reconfigure", data_schema=self._schema()
        )

    @staticmethod
    def _schema() -> vol.Schema:
        return vol.Schema(
            {
                vol.Required(CONF_KEEP_ENTITY_ID): selector(
                    {"entity": {"filter": {"domain": "todo"}}}
                ),
                vol.Required(CONF_KEEP_LIST_ID): selector({"text": {}}),
                vol.Required(CONF_ENDPOINT): selector({"text": {}}),
                vol.Optional(CONF_SECRET, default=""): selector(
                    {"text": {"type": "password", "autocomplete": "new-password"}}
                ),
            }
        )
