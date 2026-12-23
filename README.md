# Keep to HTTPS inbox bridge

Home Assistant custom integration for forwarding newly observed active items from a configured Google Keep Sync to-do entity to a configured HTTPS inbox. Version 0.1.2.

## Marketplace installation

After this candidate is published in its public GitHub repository, add the repository from **Settings → Marketplace → Add from link**, install the integration, and restart Home Assistant if Marketplace reports that a restart is required. Then add **Keep to HTTPS inbox bridge** under **Settings → Devices & services**. The first successful scan is a no-send baseline.

## Configuration

In Home Assistant, configure:

- A `todo` entity supplied by Google Keep Sync.
- The corresponding Google Keep list ID. The integration checks the entity registry unique ID against this value before reading the list.
- An HTTPS endpoint. URLs containing user information, query parameters, or fragments are rejected.
- An optional bearer credential. Leave it empty to enable baseline and local queue behavior while keeping all HTTP delivery disabled. A non-empty credential is required before any request can be sent.

The endpoint and Keep identifiers are stored in the local Home Assistant config entry. They are not embedded in this repository. Do not put credentials in the endpoint URL.

## Operation

- The first successful item snapshot establishes a no-send baseline of existing UIDs.
- Later UID snapshots queue only newly observed active items. Completed items, edits, and deletions are not forwarded.
- A remote `todo.add_item` event triggers an early scan. A one-minute reconciliation catches missed events. Local add events create short-lived suppression hints.
- The integration does not edit or delete Keep items and does not change any inventory or shopping list.
- The persistent queue keeps the original external ID, text, and first-observation Unix-millisecond timestamp through retries. Only HTTP 202 marks a message delivered.
- Temporary network errors and HTTP 408, 425, 429, and 5xx receive at most five total attempts with 5, 10, 20, and 40-second delays. HTTP 401/403 pauses delivery without marking a message as delivered. Other final failures remain stored for diagnosis and manual retry through `vf_keep_bridge.retry_failed`.
- No HTTP request is made when the credential is blank or the endpoint fails HTTPS validation.

## Credential and message storage

The credential is stored in the Home Assistant config entry. The integration does not log the credential, request body, or configured endpoint. Home Assistant config-entry storage and backups are not encrypted at rest by this integration. Pending or failed message text remains in the persistent local queue so retries can reuse the original payload; it is removed from the queue after HTTP 202.

## Limits

The Google Keep Sync to-do interface exposes item UIDs and current text but no source modification timestamp. This version therefore forwards only new active UIDs. The public to-do interface cannot prove whether two identical-text items created in a scan gap originated locally or remotely; local event hints reduce, but do not eliminate, that ambiguity.

## Local tests

Run without Home Assistant installed:

```sh
python3 -m unittest discover -s tests -v
python3 -m compileall -q custom_components tests
```

Tests use synthetic data and do not contact Google, the configured endpoint, or any external service.
