"""Independent reference definitions of the pipeline's outputs.

These deliberately do not import the state machines or the feature and rule modules: each output
is computed by brute force from the specification, so agreement with the state machines is
evidence rather than tautology.
"""

from dataclasses import dataclass

from weir.core import records
from weir.core.config import Config
from weir.core.model import Auth, Settle


@dataclass(frozen=True)
class _Features:
    count_1h: int
    sum_1h: int
    count_24h: int
    sum_24h: int
    merchants_1h: int
    ms_since_prev: int | None


def oracle_decisions(auths: list[Auth], cfg: Config) -> list[bytes]:
    """Decisions for auths given in arrival order."""
    first: dict[str, Auth] = {}
    for auth in auths:
        first.setdefault(auth.event_id, auth)
    kept = [a for a in first.values() if a.arrival_time - a.event_time <= cfg.allowed_lateness_ms]
    out: list[bytes] = []
    for auth in kept:
        mine = (auth.event_time, auth.event_id)
        prior = [
            a for a in kept if a.account_id == auth.account_id and (a.event_time, a.event_id) < mine
        ]
        in_24h = [a for a in prior if a.event_time > auth.event_time - cfg.long_window_ms]
        in_1h = [a for a in prior if a.event_time > auth.event_time - cfg.short_window_ms]
        merchants = {a.merchant_id for a in in_1h} | {auth.merchant_id}
        latest = max((a.event_time for a in in_24h), default=None)
        f = _Features(
            count_1h=len(in_1h),
            sum_1h=sum(a.amount_minor for a in in_1h),
            count_24h=len(in_24h),
            sum_24h=sum(a.amount_minor for a in in_24h),
            merchants_1h=len(merchants),
            ms_since_prev=None if latest is None else auth.event_time - latest,
        )
        fired: list[str] = []
        if f.count_1h >= cfg.velocity_count:
            fired.append("velocity")
        if f.count_24h >= cfg.spike_min_count and (
            auth.amount_minor * f.count_24h > cfg.spike_factor * f.sum_24h
        ):
            fired.append("amount_spike")
        if f.merchants_1h >= cfg.fanout_merchants:
            fired.append("merchant_fanout")
        if auth.amount_minor >= cfg.hard_cap_minor:
            fired.append("hard_cap")
        if "hard_cap" in fired or len(fired) >= 2:
            decision = "decline"
        elif fired:
            decision = "review"
        else:
            decision = "approve"
        out.append(records.decision_record(auth, f, tuple(sorted(fired)), decision))  # type: ignore[arg-type]
    return out


def oracle_recon(auths: list[Auth], settles: list[Settle], cfg: Config) -> list[bytes]:
    """Reconciliation outcomes; groups with two auths are not supported."""
    window = cfg.settle_window_ms
    out: list[bytes] = []
    ids = {a.auth_id for a in auths} | {s.auth_id for s in settles}
    for auth_id in sorted(ids):
        mine = [a for a in auths if a.auth_id == auth_id]
        assert len(mine) <= 1, "oracle_recon does not model duplicate auths"
        group = sorted(
            (s for s in settles if s.auth_id == auth_id), key=lambda s: (s.event_time, s.event_id)
        )
        if not mine:
            out.extend(
                records.recon_record("orphan_settlement", None, s, s.event_time + window)
                for s in group
            )
            continue
        a = mine[0]
        eligible = [
            s for s in group if a.event_time - window <= s.event_time <= a.event_time + window
        ]
        for s in group:
            if s not in eligible:
                out.append(
                    records.recon_record("orphan_settlement", None, s, s.event_time + window)
                )
        if not eligible:
            out.append(records.recon_record("unsettled", a, None, a.event_time + window))
            continue
        for i, s in enumerate(eligible):
            at = max(a.event_time, s.event_time)
            if i == 0:
                same = a.amount_minor == s.amount_minor
                out.append(records.recon_record("matched" if same else "amount_mismatch", a, s, at))
            else:
                out.append(records.recon_record("extra_settlement", a, s, at))
    return out
