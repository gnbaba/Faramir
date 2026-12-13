# Security Policy

## Scope & Compliance Stance

Faramir is designed exclusively for compliant ingestion of publicly accessible web feeds, forums, and HTML pages:

- **Robots & Rate Limiting:** All HTTP fetches pass through `ProtegoRobotsPolicy` and `DomainRateLimiter`. Disallowed URLs and HTTP `401`/`403`/`451` responses transition runs to `blocked_by_policy`; HTTP `402` transitions runs to `needs_paid_api`.
- **No Evasion Features:** Pull requests adding CAPTCHA solving, anti-bot/WAF bypasses, or credential stuffing will be rejected.
- **Secret Isolation:** `DATABASE_URL`, `ALERT_WEBHOOK_URL`, and `FARAMIR_LLM_API_KEY` are loaded via environment variables and are redacted or excluded from `/health` responses, CLI error output, and operational logs.
- **Untrusted Content Handling:**
  - CSV exports neutralize spreadsheet formula prefixes (`=`, `+`, `-`, `@`, `\t`, `\r`).
  - Opt-in LLM repair wraps DOM snippets in `<untrusted_dom_snippet>` boundaries, truncates payloads to 16 KiB, validates proposed selector boundaries (blocking tier/engine/pagination tampering and ReDoS nested quantifiers), and gates activation behind offline golden fixtures.
  - Raw quarantined payloads are capped at 256 KiB and HTTP responses at 5 MiB.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for suspected security vulnerabilities.

1. Contact the maintainers privately with a clear description, affected component/version, reproduction steps, and potential impact.
2. Allow maintainers time to acknowledge (target: within 72 hours) and prepare a coordinated fix before public disclosure.
3. Include minimal, non-destructive proof-of-concept steps using synthetic or local test targets only.
