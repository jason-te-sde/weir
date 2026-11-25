from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass

from weir.core.config import Config, Flaw
from weir.core.model import Auth

# (event_time, event_id, amount_minor, merchant_id)
HistoryEntry = tuple[int, str, int, str]


@dataclass(frozen=True)
class Features:
    count_1h: int
    sum_1h: int
    count_24h: int
    sum_24h: int
    merchants_1h: int
    ms_since_prev: int | None


def compute(history: Sequence[HistoryEntry], auth: Auth, cfg: Config) -> Features:
    """Features of `auth` over the entries of `history` that precede it.

    `history` is sorted ascending. An entry precedes the auth when its `(event_time, event_id)`
    is smaller; a window holds entries with `event_time > auth.event_time - window`.
    """
    ts = auth.event_time
    flawed_window = cfg.flaw is Flaw.WINDOW_OFF_BY_ONE
    long_floor = ts - cfg.long_window_ms
    short_floor = ts - cfg.short_window_ms
    if cfg.flaw is Flaw.NO_TIEBREAK:
        end = bisect_left(history, (ts + 1,))
    else:
        end = bisect_left(history, (ts, auth.event_id))

    count_1h = sum_1h = count_24h = sum_24h = 0
    merchants = {auth.merchant_id}
    latest: int | None = None
    for i in range(end - 1, -1, -1):
        t, _, amount, merchant = history[i]
        if t < long_floor or (t == long_floor and not flawed_window):
            break
        if latest is None:
            latest = t
        count_24h += 1
        sum_24h += amount
        if t > short_floor or (t == short_floor and flawed_window):
            count_1h += 1
            sum_1h += amount
            merchants.add(merchant)
    return Features(
        count_1h=count_1h,
        sum_1h=sum_1h,
        count_24h=count_24h,
        sum_24h=sum_24h,
        merchants_1h=len(merchants),
        ms_since_prev=None if latest is None else ts - latest,
    )
