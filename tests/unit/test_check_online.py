"""feature-repo Check: a missing batch value fails it; an empty 24h count does not."""

import types

import pytest

from feature_store.check_online import BATCH, STREAM, main


class FakeStore:
    """Reader answering one column dict per view, as PublishedFeatureStore.to_dict() does."""

    def __init__(self, values):
        self.values, self.asked = values, []

    def get_online_features(self, features, entity_rows):
        self.asked.append(features)
        names = [f.split(":", 1)[1] for f in features]
        columns = {"seller_sku": [entity_rows[0]["seller_sku"]]}
        columns |= {n: [self.values.get(n)] for n in names}
        return types.SimpleNamespace(to_dict=lambda: columns)


BATCH_VALUES = {"labeled_count_90d": 40, "positive_count_90d": 6, "return_or_refund_rate_90d": 0.15}


def test_published_sku_passes_even_without_live_returns():
    store = FakeStore(
        BATCH_VALUES
    )  # approved_returns_24h is None: no approved return in the last windows
    main(["APP-00001"], store=store)
    assert store.asked == [BATCH, STREAM]  # one call per view, like the Feature API


@pytest.mark.parametrize("name", list(BATCH_VALUES))
def test_missing_batch_value_fails(name):
    """What `feast get-online-features` on DB0 returned for every batch feature: null, exit 0."""
    with pytest.raises(SystemExit, match=name):
        main(["APP-00001"], store=FakeStore({**BATCH_VALUES, name: None}))
