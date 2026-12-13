# RSS / Atom Connector (Tier 1)

Public XML feed connector for RSS 2.0 and Atom feeds.

## Parsing & Safety
- Fetches `source.base_url` through the injected `Fetcher` (respecting `robots.txt`, rate limits, and conditional HTTP caching).
- Always calls `feedparser.parse(doc.body)` strictly in-memory (never passes a URL to `feedparser`).
- Tolerates `bozo=1` feeds whenever `entries` are still extracted.
- Normalizes entry fields (`id`/`link`, `published`/`published_parsed`, `updated`/`updated_parsed`, `content`/`summary`) and evaluates `selectors.yaml` with `base_url=doc.url`.
