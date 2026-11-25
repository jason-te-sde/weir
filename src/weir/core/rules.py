from weir.core.config import Config
from weir.core.features import Features


def decide(amount_minor: int, f: Features, cfg: Config) -> tuple[str, tuple[str, ...]]:
    fired: list[str] = []
    if f.count_1h >= cfg.velocity_count:
        fired.append("velocity")
    if f.count_24h >= cfg.spike_min_count and (
        amount_minor * f.count_24h > cfg.spike_factor * f.sum_24h
    ):
        fired.append("amount_spike")
    if f.merchants_1h >= cfg.fanout_merchants:
        fired.append("merchant_fanout")
    if amount_minor >= cfg.hard_cap_minor:
        fired.append("hard_cap")
    fired.sort()
    if "hard_cap" in fired or len(fired) >= 2:
        return "decline", tuple(fired)
    if fired:
        return "review", tuple(fired)
    return "approve", ()
