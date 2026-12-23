import importlib.util
import unittest
from pathlib import Path

CORE_PATH = Path(__file__).parents[1] / "custom_components/vf_keep_bridge/core.py"
SPEC = importlib.util.spec_from_file_location("vf_keep_bridge_core", CORE_PATH)
assert SPEC is not None and SPEC.loader is not None
CORE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CORE)

due_ids = CORE.due_ids
empty_store = CORE.empty_store
normalize_response = CORE.normalize_response
public_status = CORE.public_status
reconcile = CORE.reconcile
record_http_result = CORE.record_http_result
request_body = CORE.request_body
retry_delay_seconds = CORE.retry_delay_seconds
expected_keep_unique_id = CORE.expected_keep_unique_id
is_valid_https_endpoint = CORE.is_valid_https_endpoint
delivery_is_enabled = CORE.delivery_is_enabled


ENTITY = "todo.synthetic_keep_list"
LIST_ID = "synthetic-list-42"


def item(uid: str, summary: str, status: str = "needs_action") -> dict:
    return {"uid": uid, "summary": summary, "status": status}


class QueueTests(unittest.TestCase):
    def test_https_endpoint_validation(self):
        self.assertTrue(is_valid_https_endpoint("https://example.invalid/voice-inbox"))
        self.assertFalse(is_valid_https_endpoint("http://example.invalid/voice-inbox"))
        self.assertFalse(is_valid_https_endpoint("https://user:pass@example.invalid/inbox"))
        self.assertFalse(is_valid_https_endpoint("https://example.invalid/inbox?token=value"))
        self.assertFalse(is_valid_https_endpoint("https://example.invalid/inbox#section"))
        self.assertFalse(is_valid_https_endpoint("https:///missing-host"))

    def test_delivery_requires_credential_safe_endpoint_and_ready_source(self):
        endpoint = "https://example.invalid/voice-inbox"
        self.assertFalse(
            delivery_is_enabled("", endpoint, paused_for_auth=False, source_ready=True)
        )
        self.assertFalse(
            delivery_is_enabled("credential", "http://example.invalid/inbox", paused_for_auth=False, source_ready=True)
        )
        self.assertFalse(
            delivery_is_enabled("credential", endpoint, paused_for_auth=True, source_ready=True)
        )
        self.assertFalse(
            delivery_is_enabled("credential", endpoint, paused_for_auth=False, source_ready=False)
        )
        self.assertTrue(
            delivery_is_enabled("credential", endpoint, paused_for_auth=False, source_ready=True)
        )

    def test_keep_registry_unique_id_uses_configured_synthetic_list_id(self):
        self.assertEqual(
            "google_keep_sync.list.synthetic-list-42",
            expected_keep_unique_id(LIST_ID),
        )

    def test_baseline_records_existing_uids_without_queueing(self):
        store = empty_store()
        queued = reconcile(store, [item("old-1", "Synthetic existing item")], LIST_ID, 1000)
        self.assertEqual([], queued)
        self.assertTrue(store["baseline_complete"])
        self.assertEqual(["old-1"], store["seen_uids"])
        self.assertEqual({}, store["queue"])

    def test_new_active_uid_queued_once_and_payload_is_stable(self):
        store = empty_store()
        reconcile(store, [item("old-1", "Synthetic existing item")], LIST_ID, 1000)
        queued = reconcile(
            store,
            [item("old-1", "Synthetic existing item"), item("new-1", "Synthetic item A")],
            LIST_ID,
            2000,
        )
        self.assertEqual([f"keep:{LIST_ID}:new-1"], queued)
        entry = store["queue"][queued[0]]
        first = request_body(entry)
        self.assertEqual(2000, first["sourceUpdatedAt"])
        reconcile(store, [item("new-1", "Synthetic item A")], LIST_ID, 9000)
        self.assertEqual(first, request_body(entry))
        self.assertEqual([queued[0]], due_ids(store, 2000))

    def test_periodic_uid_diff_catches_item_without_remote_event(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        self.assertEqual(
            [f"keep:{LIST_ID}:missed-event"],
            reconcile(store, [item("missed-event", "Synthetic remote item")], LIST_ID, 2000),
        )

    def test_completed_new_item_is_recorded_but_not_queued(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        self.assertEqual(
            [], reconcile(store, [item("done-1", "Synthetic completed item", "completed")], LIST_ID, 2000)
        )
        self.assertIn("done-1", store["seen_uids"])

    def test_local_add_hint_suppresses_local_item(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        CORE.add_local_hint(store, "Synthetic local item", 1500)
        self.assertEqual(
            [], reconcile(store, [item("local-1", "Synthetic local item")], LIST_ID, 2000)
        )

    def test_expired_local_hint_does_not_suppress_later_remote_item(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        CORE.add_local_hint(store, "Synthetic shared text", 1000)
        self.assertEqual(
            [f"keep:{LIST_ID}:remote-1"],
            reconcile(store, [item("remote-1", "Synthetic shared text")], LIST_ID, 700_000),
        )

    def test_todo_response_requires_stable_uid(self):
        result = normalize_response(
            {ENTITY: {"items": [item("k-1", "keep text"), {"summary": "no uid"}]}},
            ENTITY,
        )
        self.assertEqual([item("k-1", "keep text")], result)

    def test_retry_backoff_is_exponential_and_capped(self):
        self.assertEqual([5, 10, 20, 40, 80, 160, 300], [retry_delay_seconds(n) for n in range(1, 8)])

    def test_only_202_marks_delivered_and_drops_payload(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        external_id = reconcile(store, [item("k-1", "payload")], LIST_ID, 2000)[0]
        result = record_http_result(store, external_id, 202, 3000)
        self.assertEqual("delivered", result)
        self.assertEqual("delivered", store["queue"][external_id]["status"])
        self.assertNotIn("raw_text", store["queue"][external_id])

    def test_network_failure_keeps_same_payload_for_retry(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        external_id = reconcile(store, [item("k-1", "payload")], LIST_ID, 2000)[0]
        before = request_body(store["queue"][external_id])
        self.assertEqual("retry_scheduled", record_http_result(store, external_id, None, 3000))
        after = request_body(store["queue"][external_id])
        self.assertEqual(before, after)
        self.assertEqual(8000, store["queue"][external_id]["next_attempt_ms"])

    def test_401_pauses_without_marking_delivered_or_consuming_attempt(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        external_id = reconcile(store, [item("k-1", "payload")], LIST_ID, 2000)[0]
        self.assertEqual("credential_error", record_http_result(store, external_id, 401, 3000))
        self.assertEqual("queued", store["queue"][external_id]["status"])
        self.assertEqual(0, store["queue"][external_id]["attempts"])

    def test_permanent_http_error_is_retained_and_diagnostic_omits_text(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        external_id = reconcile(store, [item("k-1", "synthetic private fixture")], LIST_ID, 2000)[0]
        self.assertEqual("failed", record_http_result(store, external_id, 400, 3000))
        status = public_status(store)
        self.assertEqual(1, status["failed_count"])
        self.assertNotIn("synthetic private fixture", str(status))

    def test_long_payload_is_retained_without_http_queueing(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        queued = reconcile(store, [item("k-long", "x" * 1001)], LIST_ID, 2000)
        self.assertEqual([], queued)
        entry = store["queue"][f"keep:{LIST_ID}:k-long"]
        self.assertEqual("failed", entry["status"])
        self.assertEqual("text_too_long", entry["last_error"])

    def test_retry_budget_ends_in_retained_failure(self):
        store = empty_store()
        reconcile(store, [], LIST_ID, 1000)
        external_id = reconcile(store, [item("k-1", "payload")], LIST_ID, 2000)[0]
        outcomes = [record_http_result(store, external_id, 503, 3000 + n * 1000) for n in range(5)]
        self.assertEqual(["retry_scheduled"] * 4 + ["failed"], outcomes)
        self.assertEqual("failed", store["queue"][external_id]["status"])


if __name__ == "__main__":
    unittest.main()
