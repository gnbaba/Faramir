# Hacker News Connector (Tier 1)

Public JSON API connector for Hacker News via Algolia Search (`search_by_date`).

## Query & Pagination
- Resolves `extra_params.query` if present; otherwise runs one bounded pagination pass per keyword in `source.keywords` (never space-joining keywords into AND); otherwise runs an unfiltered pass.
- Safely merges `tags`, `page`, and `query` onto `source.base_url` while preserving existing query parameters.
- Always yields page 0 unfiltered; stops on `304 Not Modified`, empty `hits`, `page + 1 >= nbPages`, or `oldest_hit_timestamp < checkpoint.last_published_at`.

## Canonical URL Identity
- Always derives `canonical_url = https://news.ycombinator.com/item?id={external_id}` so sibling comments never collide on shared external `story_url` values.
- Preserves non-blank external `url` and `story_url` fields in `raw_meta`.
