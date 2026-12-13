# Discourse Connector (Tier 1)

Public JSON API connector for Discourse forums via `/posts.json`.

## Endpoint & Pagination
- Page 1 always fetches `{base_url}/posts.json` unfiltered so contract checks observe live structure.
- Page 1 emits `next_cursor = str(max_post_id)`.
- Subsequent pages paginate via `?before={min_post_id}` up to `pagination.max_pages`, stopping on `304 Not Modified`, empty items, `min_post_id <= 1`, non-decreasing `min_post_id`, or `min_post_id <= int(checkpoint.cursor)`.

## URL Fallback
- Uses `post_url` resolved against `source.base_url` when present.
- Derives `{base_url}/t/{topic_slug}/{topic_id}/{post_number}` when `post_url` is absent.
