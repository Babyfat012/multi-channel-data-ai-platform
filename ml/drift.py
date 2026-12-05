"""Data drift of the return-risk model with Evidently.

Monitor (KFP `return-risk-monitor`, ml/training_pipeline.py): reference = the train set of the model holding
alias `production` (MLflow artifact `data/train`); current = labeled lines newer than everything that model saw
(its train + test windows); columns = the model inputs (train_lib.FEATURES) + label. Labels arrive ~30 days
after the Order, so "current" lags the calendar by that much. Drift ⇒ train, unless a challenger awaits approval.

The on-demand AWS demo of 2026-10-31 (Job infra/k8s/ml/drift-job.yaml) lives in scripts/evidence/drift_demo.py.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

# No ml.train_lib import on purpose: the demo Job mounts only this file (+ drift_demo.py). The monitor passes
# train_lib.CATEGORICAL + ["label"] and train_lib.NUMERIC itself.
# Jensen-Shannon thresholds for categoricals; others keep Evidently's default (0.1, or its numeric method's).
THRESHOLDS = {"label": 0.1}


def summarize(snapshot: dict) -> dict:
    """Condense the Evidently result: per-column score, drifted columns, alert flag.

    The comparison direction depends on the method named in the metric: a p-value drifts when BELOW the threshold,
    a distance (Jensen-Shannon...) drifts when GREATER than or equal to the threshold.
    """
    columns = {}
    for metric in snapshot["metrics"]:
        name = metric.get("metric_name", "")
        if not name.startswith("ValueDrift("):
            continue
        fields = dict(part.split("=", 1) for part in name[len("ValueDrift(") : -1].split(","))
        score, threshold = float(metric["value"]), float(fields["threshold"])
        drift = score < threshold if "p_value" in fields["method"] else score >= threshold
        columns[fields["column"]] = {
            "method": fields["method"],
            "score": score,
            "threshold": threshold,
            "drift": drift,
        }
    drifted = sorted(c for c, v in columns.items() if v["drift"])
    return {
        "columns": columns,
        "drifted": drifted,
        "alert": bool(drifted),
    }


def empty_columns(reference: pd.DataFrame, current: pd.DataFrame, columns) -> list[str]:
    """Columns with no value at all on either side (e.g. approved_returns_24h when the training data predates the stream feature's history)."""
    return sorted(c for c in columns if reference[c].isna().all() or current[c].isna().all())


def check(
    reference: pd.DataFrame,
    current: pd.DataFrame,
    html: Path,
    categorical: list[str],
    numeric: list[str] = (),
    thresholds: dict[str, float] = THRESHOLDS,
) -> dict:
    """Run DataDriftPreset (Jensen-Shannon for categoricals, Evidently's default for numerics), save HTML,
    return the summary. A numeric column empty on either side cannot be scored (Evidently raises): it is left
    out and listed under `empty`. That is a data break, not drift: it must not trigger training on broken data."""
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset

    empty = empty_columns(reference, current, numeric)
    numeric = [c for c in numeric if c not in empty]
    definition = DataDefinition(
        categorical_columns=list(categorical), numerical_columns=list(numeric)
    )

    def typed(frame):
        """Categoricals as text, numerics as float (NaN stays missing), only the checked columns."""
        out = frame[list(categorical)].astype(str)
        for col in numeric:
            out[col] = pd.to_numeric(frame[col], errors="coerce").astype("float64")
        return out

    data = [Dataset.from_pandas(typed(f), data_definition=definition) for f in (current, reference)]
    preset = DataDriftPreset(
        cat_method="jensenshannon",
        per_column_threshold={c: t for c, t in thresholds.items() if c in categorical},
    )
    snapshot = Report([preset]).run(*data)
    html.parent.mkdir(parents=True, exist_ok=True)
    snapshot.save_html(str(html))
    return summarize(snapshot.dict()) | {"empty": empty}


def unseen(frame: pd.DataFrame, *seen: pd.DataFrame) -> pd.DataFrame:
    """Lines newer than everything the production model saw: comparing it with its own test window
    would only re-measure data it was already judged on."""
    cutoff = max(pd.to_datetime(f["event_timestamp"], utc=True).max() for f in seen)
    return frame[pd.to_datetime(frame["event_timestamp"], utc=True) > cutoff]


def decide(alert: bool, current_rows: int, min_rows: int, pending: str | None) -> tuple[str, str]:
    """("train" | "skip", reason). Too few rows is checked first: a drift score on a handful of lines is noise.
    A pending challenger blocks training: otherwise persistent drift retrains every day, the challenger alias
    moves daily and promote_return_risk refuses the version the reviewer was looking at."""
    if current_rows < min_rows:
        return (
            "skip",
            f"{current_rows} new labeled lines < {min_rows} (labels lag the Order ~30 days)",
        )
    if not alert:
        return "skip", "no drift"
    if pending is not None:
        return "skip", f"drift, but challenger v{pending} is still awaiting approval"
    return "train", "drift"
