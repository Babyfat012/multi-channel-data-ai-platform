"""Check of the feature-repo job: one SKU read through the same reader as the Feature API.

    python -m check_online <seller_sku>     (cwd = the feature repo; FEAST_REDIS + FEAST_PUBLICATION_ROOT set)

Batch features come from the active publication (DB1/DB2 with the release's own registry); the 24h stream feature from
DB0 with the registry `feast apply` just wrote. `feast get-online-features` reads DB0 only, so it answered null for the
batch features and still exited 0. Exit 1 when a batch value is missing (the check SKU always has daily history) or a
view does not resolve; the 24h count may be empty (no approved return in the last windows).
"""

import sys
from pathlib import Path

if __package__:
    from .publication import load_published_store
else:
    from publication import load_published_store

BATCH = [
    "sku_return_daily:labeled_count_90d",
    "sku_return_daily:positive_count_90d",
    "sku_return_daily:return_or_refund_rate_90d",
]
STREAM = ["sku_return_24h:approved_returns_24h"]


def missing(columns: dict, features: list[str]) -> list[str]:
    """Features whose value for the single SKU is absent or null."""
    return [f for f in features if (columns.get(f.split(":", 1)[1]) or [None])[0] is None]


def main(argv=None, store=None) -> None:
    """Read the SKU per view (as the Feature API does), print the values, exit 1 on a missing batch value."""
    sku = (sys.argv[1:] if argv is None else argv)[0]
    store = store or load_published_store(Path.cwd())
    rows = [{"seller_sku": sku}]
    columns = {}
    for features in (BATCH, STREAM):
        columns |= store.get_online_features(features=features, entity_rows=rows).to_dict()
    print(f"{sku}: {columns}")
    gaps = missing(columns, BATCH)
    if gaps:
        sys.exit(f"{sku}: no published value for {gaps}")


if __name__ == "__main__":
    main()
