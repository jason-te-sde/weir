"""Count the event-time timers that only a seeded scenario's final flush heartbeat fires.

Run from the repository root: `uv run python bench/results/flush-timers/count.py`. It uses only the
state machines and the generator, the same way the reference runtime does, so it runs on any
commit. A timer fires at the flush when it is later than the last watermark before it: the lowest,
over the partitions, of each partition's last arrival before the flush, minus the allowed lateness
and 1 ms, as Flink's bounded-out-of-orderness watermark computes it.
"""

from collections import defaultdict

from weir.core import account, recon
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Event, Settle
from weir.gen.scenario import ScenarioSpec, generate

NO_WATERMARK = -(2**63)
SEEDS = (1, 2, 3, 38884665134, 99833358158, 45524330438)  # the CI seeds, then the soak's


def timers_left(seed: int, cfg: Config) -> tuple[int, int, int]:
    """Timers left for the flush: the account timers, the busiest account's, the recon timers."""
    records = generate(ScenarioSpec(seed), cfg)
    flush = max(r.arrival_time for r in records)
    partitions = {r.partition for r in records}
    last = min(
        max(r.arrival_time for r in records if r.partition == p and r.arrival_time < flush)
        for p in partitions
    )
    watermark = last - cfg.allowed_lateness_ms - 1

    states: dict[str, account.AccountState | None] = {}
    timers: dict[str, set[int]] = defaultdict(set)
    for r in records:
        item = decode(r.value, r.arrival_time, cfg)
        if not isinstance(item, (Auth, Settle)):
            continue
        step = account.on_event(states.get(item.account_id), item, NO_WATERMARK, cfg)
        states[item.account_id] = step.state
        timers[item.account_id].update(step.timers)
    forwards: list[Event] = []
    for key in sorted(timers):
        for ts in sorted(timers[key]):
            step = account.on_timer(states.get(key), ts, ts, cfg)
            states[key] = step.state
            forwards.extend(step.forwards)
    rstates: dict[str, recon.ReconState | None] = {}
    rtimers: dict[str, set[int]] = defaultdict(set)
    for event in forwards:
        rstep = recon.on_event(rstates.get(event.auth_id), event, NO_WATERMARK, cfg)
        rstates[event.auth_id] = rstep.state
        rtimers[event.auth_id].update(rstep.timers)

    per_account = [sum(1 for t in ts if t > watermark) for ts in timers.values()]
    left_recon = sum(1 for ts in rtimers.values() for t in ts if t > watermark)
    return sum(per_account), max(per_account), left_recon


if __name__ == "__main__":
    cfg = Config(settle_window_ms=7_200_000)  # the harness's settlement window
    print("seed account-timers busiest-account recon-timers")
    for seed in SEEDS:
        print(seed, *timers_left(seed, cfg))
