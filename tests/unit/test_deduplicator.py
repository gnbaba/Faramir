from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from uuid import UUID

from faramir.domain.models import Mention, SimHashCandidate
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import compute_content_hash
from faramir.ports.processing import Deduplicator


class SpyMentionRepo:
    def __init__(
        self,
        existing_urls: Mapping[str, tuple[str, str]] | None = None,
        recent_simhashes: Sequence[SimHashCandidate] = (),
    ) -> None:
        self._existing_urls = dict(existing_urls or {})
        self._recent_simhashes = tuple(recent_simhashes)
        self.find_urls_calls: list[list[str]] = []
        self.find_simhashes_calls: list[datetime] = []

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        self.find_urls_calls.append(list(urls))
        return {u: self._existing_urls[u] for u in urls if u in self._existing_urls}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        self.find_simhashes_calls.append(since)
        return self._recent_simhashes

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


def _make_mention(
    external_id: str,
    *,
    source_id: str = "hn-main",
    url: str | None = None,
    body: str = "Sample mention body",
    simhash: int = 0b1010101010,
) -> Mention:
    canonical_url = url or f"https://example.com/posts/{external_id}"
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        fetched_at=datetime(2026, 3, 10, 12, 0, tzinfo=UTC),
        body=body,
        content_hash=compute_content_hash(None, f"{external_id}:{body}"),
        simhash=simhash,
        selector_version="1.0.0",
    )


def test_empty_batch_skips_repo_calls_and_satisfies_protocol() -> None:
    repo = SpyMentionRepo()
    deduper = TwoStageDeduplicator(repo)
    assert isinstance(deduper, Deduplicator)

    result = deduper.deduplicate([])
    assert result.unique_mentions == ()
    assert result.exact_duplicates_dropped == 0
    assert result.near_duplicates_clustered == 0
    assert repo.find_urls_calls == []
    assert repo.find_simhashes_calls == []


def test_stage_1a_in_batch_last_write_wins_by_source_and_external_id() -> None:
    repo = SpyMentionRepo()
    deduper = TwoStageDeduplicator(repo)

    first = _make_mention("id-1", body="old text", simhash=0)
    second = _make_mention("id-2", body="other text", simhash=0)
    updated_first = _make_mention("id-1", body="updated text", simhash=0)

    result = deduper.deduplicate([first, second, updated_first])
    assert result.exact_duplicates_dropped == 1
    assert [m.external_id for m in result.unique_mentions] == ["id-2", "id-1"]
    assert result.unique_mentions[1].body == "updated text"


def test_stage_1b_cross_id_url_dedupe_against_db_and_in_batch() -> None:
    db_url = "https://example.com/shared-db"
    batch_url = "https://example.com/shared-batch"
    repo = SpyMentionRepo(
        existing_urls={db_url: ("hn-main", "existing-id")},
        recent_simhashes=(),
    )
    deduper = TwoStageDeduplicator(repo)

    m_db_dup = _make_mention("new-id-1", url=db_url)
    m_batch_1 = _make_mention("new-id-2", url=batch_url, simhash=0)
    m_batch_2 = _make_mention("new-id-3", url=batch_url, simhash=0)

    result = deduper.deduplicate([m_db_dup, m_batch_1, m_batch_2])
    assert result.exact_duplicates_dropped == 2
    assert [m.external_id for m in result.unique_mentions] == ["new-id-2"]
    assert len(repo.find_simhashes_calls) == 1


def test_stage_1b_all_dropped_skips_find_recent_simhashes() -> None:
    db_url = "https://example.com/already-owned"
    repo = SpyMentionRepo(
        existing_urls={db_url: ("other-source", "ext-9")},
        recent_simhashes=(
            SimHashCandidate(simhash=12345, content_hash="a" * 64, near_dup_cluster_id=None),
        ),
    )
    deduper = TwoStageDeduplicator(repo)

    result = deduper.deduplicate([_make_mention("ext-1", url=db_url)])
    assert result.unique_mentions == ()
    assert result.exact_duplicates_dropped == 1
    assert len(repo.find_urls_calls) == 1
    assert repo.find_simhashes_calls == []


def test_edited_post_with_same_identity_passes_through_without_self_clustering() -> None:
    url = "https://example.com/posts/post-1"
    same_simhash = 0b111100001111
    repo = SpyMentionRepo(
        existing_urls={url: ("hn-main", "post-1")},
        recent_simhashes=(
            SimHashCandidate(
                simhash=same_simhash,
                content_hash="b" * 64,
                near_dup_cluster_id="cluster-old",
            ),
        ),
    )
    deduper = TwoStageDeduplicator(repo)

    edited = _make_mention("post-1", url=url, body="edited content", simhash=same_simhash)
    result = deduper.deduplicate([edited])

    assert result.exact_duplicates_dropped == 0
    assert result.near_duplicates_clustered == 0
    assert len(result.unique_mentions) == 1
    assert result.unique_mentions[0].near_dup_cluster_id is None


def test_stage_2_clusters_historical_and_in_batch_ignoring_zero_simhash() -> None:
    now = datetime(2026, 3, 15, 8, 0, tzinfo=UTC)
    repo = SpyMentionRepo(
        recent_simhashes=(
            SimHashCandidate(simhash=0, content_hash="0" * 64, near_dup_cluster_id="zero-cluster"),
            SimHashCandidate(
                simhash=0b111111110000,
                content_hash="c" * 64,
                near_dup_cluster_id=None,
            ),
        )
    )
    deduper = TwoStageDeduplicator(
        repo,
        simhash_window_days=7,
        hamming_threshold=3,
        clock=lambda: now,
    )

    m_zero = _make_mention("z-1", simhash=0)
    m_hist_near = _make_mention("h-1", simhash=0b111111110011)  # distance 2
    m_batch_anchor = _make_mention("b-1", simhash=0b1000000000000001)
    m_batch_near = _make_mention("b-2", simhash=0b1000000000000011)  # distance 1 from b-1

    result = deduper.deduplicate([m_zero, m_hist_near, m_batch_anchor, m_batch_near])

    assert repo.find_simhashes_calls == [now - timedelta(days=7)]
    assert result.exact_duplicates_dropped == 0
    assert result.near_duplicates_clustered == 2
    by_id = {m.external_id: m for m in result.unique_mentions}
    assert by_id["z-1"].near_dup_cluster_id is None
    assert by_id["h-1"].near_dup_cluster_id == "c" * 64
    assert by_id["b-1"].near_dup_cluster_id is None
    assert by_id["b-2"].near_dup_cluster_id == m_batch_anchor.content_hash


def test_protocol_three_arg_invocation_bypasses_repo() -> None:
    repo = SpyMentionRepo()
    deduper: Deduplicator = TwoStageDeduplicator(repo)

    m1 = _make_mention("p-1", simhash=0b101010)
    result = deduper.deduplicate(
        [m1],
        {},
        [SimHashCandidate(simhash=0b101011, content_hash="d" * 64, near_dup_cluster_id="cl-1")],
    )
    assert repo.find_urls_calls == []
    assert repo.find_simhashes_calls == []
    assert result.near_duplicates_clustered == 1
    assert result.unique_mentions[0].near_dup_cluster_id == "cl-1"
