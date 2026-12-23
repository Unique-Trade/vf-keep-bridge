from datetime import timedelta

DOMAIN = "vf_keep_bridge"
CONF_SECRET = "secret"
CONF_KEEP_ENTITY_ID = "keep_entity_id"
CONF_KEEP_LIST_ID = "keep_list_id"
CONF_ENDPOINT = "endpoint"

STORE_VERSION = 1
STORE_KEY_PREFIX = DOMAIN
SCAN_INTERVAL = timedelta(minutes=1)
REQUEST_TIMEOUT_SECONDS = 10
MAX_ATTEMPTS = 5
RETRY_BASE_SECONDS = 5
SERVICE_RETRY_FAILED = "retry_failed"
