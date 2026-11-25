"""Recompute the pipeline's outputs from the archived input with PySpark.

This is deliberately a second implementation. Dedup is a window function, features are a
self-join, rules are a `CASE`, reconciliation is the closed form: no state machine, no timer.
Only decoding and record formatting are shared with the stream, so agreement is evidence.
"""

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import types as T

from weir.batch.archive import archive_path
from weir.core import records
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Event, Heartbeat, Rejected, Settle
from weir.reference.runtime import Outputs

_DECODED = T.StructType(
    [
        T.StructField("kind", T.StringType()),
        T.StructField("partition", T.LongType()),
        T.StructField("offset", T.LongType()),
        T.StructField("arrival_time", T.LongType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("auth_id", T.StringType()),
        T.StructField("account_id", T.StringType()),
        T.StructField("merchant_id", T.StringType()),
        T.StructField("amount_minor", T.LongType()),
        T.StructField("currency", T.StringType()),
        T.StructField("event_time", T.LongType()),
        T.StructField("reason", T.StringType()),
        T.StructField("raw", T.BinaryType()),
    ]
)


@dataclass(frozen=True)
class _Features:
    """What `records.decision_record` reads from a features object."""

    count_1h: int
    sum_1h: int
    count_24h: int
    sum_24h: int
    merchants_1h: int
    ms_since_prev: int | None


def _decode_row(row: Row, cfg: Config) -> tuple[Any, ...] | None:
    value = None if row["value"] is None else bytes(row["value"])
    position = (row["partition"], row["offset"], row["timestamp"])
    item = decode(value, row["timestamp"], cfg)
    if isinstance(item, Heartbeat):
        return None
    if isinstance(item, Rejected):
        return (
            "rejected",
            *position,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            item.reason,
            item.raw,
        )
    if isinstance(item, Auth):
        fields = (item.event_id, item.auth_id, item.account_id, item.merchant_id)
        return (
            "auth",
            *position,
            *fields,
            item.amount_minor,
            item.currency,
            item.event_time,
            None,
            None,
        )
    return (
        "settle",
        *position,
        item.event_id,
        item.auth_id,
        item.account_id,
        None,
        item.amount_minor,
        item.currency,
        item.event_time,
        None,
        None,
    )


def _auth(row: Row, prefix: str = "") -> Auth:
    return Auth(
        row[f"{prefix}event_id"],
        row[f"{prefix}auth_id"],
        row[f"{prefix}account_id"],
        row[f"{prefix}merchant_id"],
        row[f"{prefix}amount_minor"],
        row[f"{prefix}currency"],
        row[f"{prefix}event_time"],
        row[f"{prefix}arrival_time"],
    )


def _settle(row: Row) -> Settle:
    return Settle(
        row["event_id"],
        row["auth_id"],
        row["account_id"],
        row["amount_minor"],
        row["currency"],
        row["event_time"],
        row["arrival_time"],
    )


def _event(row: Row) -> Event:
    return _auth(row) if row["kind"] == "auth" else _settle(row)


def _sorted(items: list[bytes]) -> tuple[bytes, ...]:
    return tuple(sorted(items))


def _decisions(auths: DataFrame, cfg: Config) -> list[bytes]:
    """Features by a self-join over the same account's earlier auths, then rules by CASE."""
    spark = auths.sparkSession
    auths.createOrReplaceTempView("kept_auths")
    joined = spark.sql(
        f"""
        SELECT a.event_id, MAX(a.auth_id) AS auth_id, MAX(a.account_id) AS account_id,
               MAX(a.merchant_id) AS merchant_id, MAX(a.amount_minor) AS amount_minor,
               MAX(a.currency) AS currency, MAX(a.event_time) AS event_time,
               MAX(a.arrival_time) AS arrival_time,
               COUNT(b.event_id) AS count_24h,
               COALESCE(SUM(b.amount_minor), 0) AS sum_24h,
               COUNT(CASE WHEN b.event_time > a.event_time - {cfg.short_window_ms}
                          THEN 1 END) AS count_1h,
               COALESCE(SUM(CASE WHEN b.event_time > a.event_time - {cfg.short_window_ms}
                                 THEN b.amount_minor END), 0) AS sum_1h,
               SIZE(ARRAY_DISTINCT(ARRAY_UNION(
                   COLLECT_SET(CASE WHEN b.event_time > a.event_time - {cfg.short_window_ms}
                                    THEN b.merchant_id END),
                   ARRAY(MAX(a.merchant_id))))) AS merchants_1h,
               MAX(a.event_time) - MAX(b.event_time) AS ms_since_prev
        FROM kept_auths a
        LEFT JOIN kept_auths b
          ON b.account_id = a.account_id
         AND (b.event_time < a.event_time
              OR (b.event_time = a.event_time AND b.event_id < a.event_id))
         AND b.event_time > a.event_time - {cfg.long_window_ms}
        GROUP BY a.event_id
        """
    )
    joined.createOrReplaceTempView("auth_features")
    decided = spark.sql(
        f"""
        WITH fired AS (
          SELECT *,
            ARRAY_COMPACT(ARRAY(
              CASE WHEN count_24h >= {cfg.spike_min_count}
                    AND amount_minor * count_24h > {cfg.spike_factor} * sum_24h
                   THEN 'amount_spike' END,
              CASE WHEN amount_minor >= {cfg.hard_cap_minor} THEN 'hard_cap' END,
              CASE WHEN merchants_1h >= {cfg.fanout_merchants} THEN 'merchant_fanout' END,
              CASE WHEN count_1h >= {cfg.velocity_count} THEN 'velocity' END
            )) AS rules
          FROM auth_features)
        SELECT *,
          CASE WHEN ARRAY_CONTAINS(rules, 'hard_cap') OR SIZE(rules) >= 2 THEN 'decline'
               WHEN SIZE(rules) = 1 THEN 'review'
               ELSE 'approve' END AS decision
        FROM fired
        """
    )
    out = []
    for row in decided.collect():
        features = _Features(
            row["count_1h"],
            row["sum_1h"],
            row["count_24h"],
            row["sum_24h"],
            row["merchants_1h"],
            row["ms_since_prev"],
        )
        out.append(
            records.decision_record(
                _auth(row),
                features,  # type: ignore[arg-type]
                tuple(row["rules"]),
                row["decision"],
            )
        )
    return out


def _recon(auths: DataFrame, settles: DataFrame, cfg: Config) -> list[bytes]:
    """The closed form: a settlement within the window of its auth is eligible, the first
    eligible one (by event time, then id) matches, later ones are extra; every other settlement
    is an orphan; an auth with no eligible settlement is unsettled."""
    spark = auths.sparkSession
    window = cfg.settle_window_ms
    auths.createOrReplaceTempView("recon_auths")
    settles.createOrReplaceTempView("recon_settles")
    pairs = spark.sql(
        f"""
        SELECT s.*, a.event_id AS a_event_id, a.event_time AS a_event_time,
               a.amount_minor AS a_amount_minor, a.merchant_id AS a_merchant_id,
               a.account_id AS a_account_id, a.arrival_time AS a_arrival_time,
               a.currency AS a_currency, a.auth_id AS a_auth_id,
               (a.event_id IS NOT NULL
                AND s.event_time BETWEEN a.event_time - {window} AND a.event_time + {window})
                 AS eligible
        FROM recon_settles s LEFT JOIN recon_auths a ON a.auth_id = s.auth_id
        """
    )
    pairs.createOrReplaceTempView("recon_pairs")
    ranked = spark.sql(
        """
        SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY auth_id ORDER BY eligible DESC, event_time, event_id) AS rn
        FROM recon_pairs
        """
    )
    out: list[bytes] = []
    for row in ranked.collect():
        settle = _settle(row)
        if not row["eligible"]:
            out.append(
                records.recon_record("orphan_settlement", None, settle, settle.event_time + window)
            )
            continue
        auth = _auth(row, "a_")
        at = max(auth.event_time, settle.event_time)
        if row["rn"] == 1:
            same = auth.amount_minor == settle.amount_minor
            out.append(
                records.recon_record("matched" if same else "amount_mismatch", auth, settle, at)
            )
        else:
            out.append(records.recon_record("extra_settlement", auth, settle, at))
    unsettled = spark.sql(
        """
        SELECT a.* FROM recon_auths a
        WHERE NOT EXISTS (
          SELECT 1 FROM recon_pairs p WHERE p.a_auth_id = a.auth_id AND p.eligible)
        """
    )
    for row in unsettled.collect():
        auth = _auth(row)
        out.append(records.recon_record("unsettled", auth, None, auth.event_time + window))
    return out


def _refuse_twin_auths(auths: DataFrame) -> None:
    twins = auths.groupBy("auth_id").count().where("count > 1").collect()
    if twins:
        names = ", ".join(sorted(f"{row['auth_id']!r} ({row['count']} auths)" for row in twins))
        raise ValueError(
            f"auth_id has more than one auth, which the closed form does not model: {names}"
        )


def run_backfill(archive_dir: Path, cfg: Config, exclude_late: bool) -> Outputs:
    """Decisions, reconciliation, late and dead-letter records from `weir.events.parquet`.

    Dedup is global by `event_id` and ignores `dedup_horizon_ms`. Under ruling R5 an event id is
    unique across accounts, so this agrees with the stream's per-account dedup as long as
    duplicates arrive within the horizon.

    With `exclude_late` the late events are dropped before features and reconciliation, as the
    stream drops them; without it they take part like on-time events. The late and dead-letter
    records are the same either way.
    """
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("weir-backfill")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.pyspark.python", sys.executable)
        .getOrCreate()
    )
    try:
        raw = spark.read.parquet(str(archive_path(archive_dir, "weir.events")))
        decoded = spark.createDataFrame(
            raw.rdd.map(lambda row: _decode_row(row, cfg)).filter(bool), _DECODED
        )
        rejected = decoded.where("kind = 'rejected'")
        events = decoded.where("kind <> 'rejected'")
        events.createOrReplaceTempView("events")
        ranked = spark.sql(
            """
            SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY partition, offset) AS rn
            FROM events
            """
        )
        ranked.cache()
        duplicates = ranked.where("rn > 1")
        firsts = ranked.where("rn = 1").drop("rn")
        lateness = f"arrival_time - event_time > {cfg.allowed_lateness_ms}"
        late = firsts.where(lateness)
        kept = firsts.where(f"NOT ({lateness})") if exclude_late else firsts
        _refuse_twin_auths(firsts.where("kind = 'auth'"))
        auths = kept.where("kind = 'auth'").cache()
        settles = kept.where("kind = 'settle'")

        dlq = [
            records.dlq_record(
                Rejected(row["reason"], row["arrival_time"], row["raw"] and bytes(row["raw"]))
            )
            for row in rejected.collect()
        ]
        dlq += [records.duplicate_record(_event(row)) for row in duplicates.collect()]
        late_records = [records.late_record(_event(row), "late") for row in late.collect()]
        return Outputs(
            _sorted(_decisions(auths, cfg)),
            _sorted(_recon(auths, settles, cfg)),
            _sorted(late_records),
            _sorted(dlq),
        )
    finally:
        spark.stop()
