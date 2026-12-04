"""scripts/evidence/drift_demo: how one training_lines file is sliced into (reference, current) pairs."""

import pandas as pd
import pytest

from scripts.evidence.drift_demo import comparisons


def test_comparisons_split_by_reference_window_and_channel():
    """The first N days are the reference; channel_shift keeps only the later part of one Channel; an absent Channel ⇒ clear error."""
    frame = pd.DataFrame(
        {
            "event_timestamp": pd.to_datetime(
                ["2026-01-01", "2026-01-05", "2026-02-10", "2026-02-11", "2026-02-12"], utc=True
            ),
            "channel": ["amazon", "shopee", "amazon", "shopee", "shopee"],
            "seller_sku": ["A", "B", "A", "B", "B"],
            "label": [0, 1, 0, 1, 0],
        }
    )
    pairs = comparisons(frame, reference_days=30, shift_channel="shopee")
    assert [len(x) for x in pairs["stable"]] == [2, 3]
    ref, cur = pairs["channel_shift"]
    assert len(ref) == 2 and set(cur["channel"]) == {"shopee"} and len(cur) == 2
    assert "channel_shift" not in comparisons(frame, 30)
    with pytest.raises(ValueError, match="walmart"):
        comparisons(frame, 30, shift_channel="walmart")
