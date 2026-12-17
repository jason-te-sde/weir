import enum
from collections.abc import Mapping
from dataclasses import dataclass


class Flaw(enum.Enum):
    NONE = "none"
    AT_LEAST_ONCE_SINK = "at_least_once_sink"
    ARRIVAL_ORDER = "arrival_order"
    NO_TIEBREAK = "no_tiebreak"
    FORWARD_LATE = "forward_late"
    WINDOW_OFF_BY_ONE = "window_off_by_one"
    DEDUP_AFTER_LATE = "dedup_after_late"


@dataclass(frozen=True)
class Config:
    allowed_lateness_ms: int = 2_000
    future_skew_ms: int = 300_000
    dedup_horizon_ms: int = 86_400_000
    short_window_ms: int = 3_600_000
    long_window_ms: int = 86_400_000
    settle_window_ms: int = 259_200_000
    # Cleanup timers are rounded up to this grid, so an account has at most one per slot however
    # many events it gets. A later cleanup keeps state longer and changes no output
    # (docs/design/0013).
    cleanup_grid_ms: int = 3_600_000
    velocity_count: int = 5
    spike_min_count: int = 3
    spike_factor: int = 5
    fanout_merchants: int = 5
    hard_cap_minor: int = 500_000
    max_amount_minor: int = 1_000_000_000
    currency: str = "USD"
    schema_version: int = 1
    flaw: Flaw = Flaw.NONE

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Config":
        flaw = Flaw.NONE
        if "WEIR_FLAW" in env:
            value = env["WEIR_FLAW"]
            try:
                flaw = Flaw(value)
            except ValueError:
                allowed = ", ".join(f.value for f in Flaw)
                raise ValueError(f"WEIR_FLAW={value!r} is not one of: {allowed}") from None
        defaults = cls()
        return cls(
            flaw=flaw,
            settle_window_ms=_int(env, "WEIR_SETTLE_WINDOW_MS", defaults.settle_window_ms),
            allowed_lateness_ms=_int(env, "WEIR_ALLOWED_LATENESS_MS", defaults.allowed_lateness_ms),
        )


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    if name not in env:
        return default
    try:
        return int(env[name])
    except ValueError:
        raise ValueError(f"{name}={env[name]!r} is not an integer") from None
