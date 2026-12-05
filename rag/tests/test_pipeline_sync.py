"""R-01: an edited or deleted policy must leave neither its raw document nor its old chunks behind."""

import os

import pytest

from rag import pipeline


class FakeS3:
    """Just the s3fs calls `upload` makes, over a dict of keys."""

    def __init__(self, keys):
        """Start with these raw keys already on S3."""
        self.keys = set(keys)

    def put_file(self, local, key):
        """Upload one file."""
        self.keys.add(key)

    def glob(self, pattern):
        """Keys under raw/ ending in .md (the only pattern upload uses)."""
        prefix = pattern.removesuffix("*.md")
        return sorted(k for k in self.keys if k.startswith(prefix) and k.endswith(".md"))

    def rm(self, key):
        """Delete one key."""
        self.keys.remove(key)


@pytest.fixture
def s3(monkeypatch):
    """raw/ holds a policy that was since removed from the corpus, plus an older copy of a current one."""
    fake = FakeS3(
        {"b/rag/raw/removed-policy.md", "b/rag/raw/walmart-returns.md", "b/rag/notes.txt"}
    )
    monkeypatch.setenv("RAG_ROOT", "s3://b/rag")
    monkeypatch.setattr(pipeline, "_fs", lambda: fake)
    return fake


def test_upload_mirrors_the_corpus_and_deletes_removed_documents(s3, tmp_path):
    """Current documents are uploaded, a document gone from the corpus is deleted, other keys are untouched."""
    for name in ("walmart-returns.md", "tiktok-shop-returns.md"):
        (tmp_path / name).write_text("# Policy\ntext")
    pipeline.upload(tmp_path)
    assert s3.keys == {
        "b/rag/raw/walmart-returns.md",
        "b/rag/raw/tiktok-shop-returns.md",
        "b/rag/notes.txt",
    }


def test_upload_refuses_an_empty_corpus_instead_of_wiping_raw(s3, tmp_path):
    """A wrong corpus path must not delete every raw document."""
    before = set(s3.keys)
    with pytest.raises(SystemExit, match="no \\*.md"):
        pipeline.upload(tmp_path)
    assert s3.keys == before


def test_prune_refuses_to_empty_the_online_store():
    """No chunks to keep means a broken chunks.parquet, never 'delete everything'."""
    with pytest.raises(ValueError, match="refusing"):
        pipeline.prune_online(None, [])


def test_prune_deletes_only_chunks_gone_from_the_parquet(tmp_path, monkeypatch):
    """Real Feast write into a disposable pgvector, then prune: the edited chunk's old row is gone, the rest stay."""
    if not os.environ.get("RAG_PG_HOST"):
        pytest.skip("set RAG_PG_HOST/PORT/USER/PASSWORD to a disposable local pgvector")
    assert os.environ["RAG_PG_HOST"] in ("127.0.0.1", "localhost"), "test pgvector must be local"
    pd = pytest.importorskip("pandas")
    pytest.importorskip("feast")
    pytest.importorskip("psycopg")
    from rag.feature_store.features import chunk, policy_chunks

    monkeypatch.setenv("FEAST_RAG_REGISTRY", str(tmp_path / "registry.db"))
    store = pipeline.open_store()
    store.apply([chunk, policy_chunks])

    def write(ids):
        """Write one row per chunk id, the way load() does."""
        store.write_to_online_store(
            pipeline.FEATURE_VIEW,
            pd.DataFrame(
                {
                    "chunk_id": ids,
                    "embedding": [[1.0] + [0.0] * 383 for _ in ids],
                    "text": ids,
                    "doc_id": ["walmart-returns"] * len(ids),
                    "heading": ["Window"] * len(ids),
                    "embedding_model": [pipeline.MODEL] * len(ids),
                    "event_timestamp": pd.Timestamp.now(tz="UTC"),
                }
            ),
        )

    table = f'"{store.project}_{pipeline.FEATURE_VIEW}"'
    with pipeline._pg() as conn:
        conn.execute(f"DELETE FROM {table}")
    write(["keep", "old-version"])
    write(["keep", "new-version"])  # the policy was edited: new content hash, old row still there
    assert pipeline.prune_online(store, ["keep", "new-version"]) > 0
    with pipeline._pg() as conn:
        left = conn.execute(f"SELECT count(DISTINCT entity_key) FROM {table}").fetchone()[0]
    assert left == 2
    rows = pipeline.get_chunks(store, ["keep", "new-version", "old-version"])
    assert [r["text"] for r in rows] == ["keep", "new-version", None]
