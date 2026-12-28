from __future__ import annotations

from enum import IntEnum, StrEnum


class ConnectorType(StrEnum):
    DISCOURSE = "discourse"
    HACKER_NEWS = "hacker_news"
    JSON_API = "json_api"
    RSS_ATOM = "rss_atom"
    STATIC_HTML = "static_html"


class ConnectorTier(IntEnum):
    API_FEED = 1
    STATIC_HTML = 2
    DYNAMIC_BROWSER = 3


class ParserEngine(StrEnum):
    JSON_PATH = "json_path"
    XML_FEED = "xml_feed"
    PARSEL_HTML = "parsel_html"


class PaginationMode(StrEnum):
    NONE = "none"
    PAGE_PARAM = "page_param"
    CURSOR = "cursor"
    NEXT_LINK = "next_link"


class RunStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    QUARANTINED = "quarantined"
    BLOCKED_BY_POLICY = "blocked_by_policy"
    NEEDS_PAID_API = "needs_paid_api"
    FAILED = "failed"


class QuarantineStatus(StrEnum):
    PENDING_REVIEW = "pending_review"
    HEALED = "healed"
    REPLAYED = "replayed"
    DISCARDED = "discarded"


class SelectorOrigin(StrEnum):
    GIT_SEED = "git_seed"
    HUMAN = "human"
    SELF_HEAL_MEMORY = "self_heal_memory"
    SELF_HEAL_STRUCTURAL = "self_heal_structural"
    SELF_HEAL_LLM = "self_heal_llm"


class AutoHealMode(StrEnum):
    OFF = "off"
    DETERMINISTIC = "deterministic"
    FULL = "full"


class HttpProfile(StrEnum):
    POLITE = "polite"
    BROWSER = "browser"


class AlertSeverity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class ExpectedFieldType(StrEnum):
    STR = "str"
    URL = "url"
    DATETIME_UTC = "datetime_utc"
    FLOAT = "float"
    INT = "int"


class LlmErrorCategory(StrEnum):
    AUTH_FAILED = "auth_failed"
    QUOTA_EXHAUSTED = "quota_exhausted"
    MODEL_NOT_FOUND = "model_not_found"
    MODEL_GONE = "model_gone"
    RATE_LIMITED = "rate_limited"
    TIMEOUT = "timeout"
    TOKEN_LIMIT_EXHAUSTED = "token_limit_exhausted"
    CONNECTION_ERROR = "connection_error"
    INVALID_RESPONSE = "invalid_response"
    PROVIDER_ERROR = "provider_error"
