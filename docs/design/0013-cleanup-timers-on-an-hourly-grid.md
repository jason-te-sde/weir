# 0013: Account cleanup timers are rounded up to an hourly grid

## Context

The three-machine soak ([docs/multihost-soak.md](../multihost-soak.md), attempt 2) failed one run
of three, and in all three the checkpoint taken when production ended was held up by the `account`
operator: its barrier took 113 s and 115 s to get through in the two runs that passed, and more
than the 120 s timeout in the one that failed. With no failed checkpoint tolerated
([ADR 0011](0011-checkpoint-timeout-below-transaction-timeout.md)) the job then failed over to a
checkpoint from before the end of production, met the same wait again, and the harness stopped
after 180 s without new committed output
([issue #10](https://github.com/jason-te-sde/weir/issues/10)).

The cause, inferred from a count and the waits it matches (no thread dump was taken), is the
number of timers the final flush heartbeat fires. `account.on_event` registers
every timer an event will need ([ADR 0010](0010-python-timers-and-checkpoints.md)): a processing
timer at its `event_time` and a cleanup timer at `event_time` plus the longer of the 24-hour
window and the 24-hour deduplication horizon, plus 1 ms. A late event's deduplication entry gets a
cleanup timer at the same delay. A seeded scenario's normal traffic spans six hours, less than that
delay, so almost none of the cleanup timers fire while it is replayed. They all wait for the final
flush heartbeat ([ADR 0002](0002-heartbeats-not-idleness.md)), which moves the watermark past every
one of them at once.

A watermark advance fires every timer it passes inside `processWatermark`, before the operator
reads the checkpoint barrier behind it ([ADR 0012](0012-paced-replays.md) met this with unpaced
replays). With one element per Python bundle (ADR 0010) every timer is a separate round trip to the
Python worker, which reads the account's state, decodes it, re-encodes it and writes it back.

## Evidence

- The timers only the flush fires, counted with the state machines the way the reference runtime
  runs them ([`count.py`](../../bench/results/flush-timers/count.py),
  [`before.txt`](../../bench/results/flush-timers/before.txt)): 39,781, 41,515 and 41,464
  `account` timers for the three soak seeds, and 38,750 to 40,601 for CI's seeds 1 to 3. Of them,
  about 2,400 belong to one account, `acct-hot`, the scenario's 2,000 authorizations in an hour,
  whose state is also the largest to decode. The reconciliation operator has 2: the harness's 2-hour
  settlement window is shorter than the replay, so its expiry timers fire as the run goes. That is
  why the barrier waited on `account` and passed `recon` at once.
- The waits match the count. From the broker's transaction log, the two `account` subtasks passed
  the end-of-production barrier 98 and 113 s (seed 38884665134) and 92 and 115 s (seed
  99833358158) after the checkpoint before it. With about 40,000 timers split between two
  subtasks, that is about 5 to 6 ms per timer. This rate is the wait divided by the count; no
  per-timer time was measured and no thread dump was taken.

## Decision

- `account.on_event` rounds every cleanup timer up to the next multiple of
  `Config.cleanup_grid_ms`, 1 hour, with the same earliest time as before. The processing timer is
  unchanged. Flink keeps one timer per key and timestamp, so an account has at most one cleanup
  timer per hour of event time, however many events it gets.
- The generator's flush heartbeat adds the grid to its lead, so it still fires every timer
  (ADR 0002).
- `tests/unit/test_scenario.py` bounds the timers the default scenario leaves for its flush: at
  6 ms each, they must fit in a quarter of the checkpoint timeout even if one subtask had them all.
  It also checks that the flush's watermark reaches every timer.
  `tests/unit/test_account.py` checks that the events of an hour share at most two cleanup slots,
  never earlier than before.

After the change the flush fires 2,739 to 2,773 timers for the same six seeds, 8 of them in the
busiest account ([`after.txt`](../../bench/results/flush-timers/after.txt)).

## Why no output changes

A cleanup timer emits nothing of its own. When it fires at slot `S`, `on_timer` processes only the
pending events whose `event_time` is `S`, and their processing timer is the same timer; it
processes them before it trims. The trim keeps the history entries after `S` minus 24 hours. A
timer fires only once the watermark has reached it, and an event at or behind the watermark is not
accepted, so every event accepted later has an `event_time` after `S`, and the entries its decision
reads are all after `S` minus 24 hours (with the off-by-one flaw too, which also reads the entry at
exactly 24 hours). The deduplication entries are evicted by the watermark in `on_event`, not by the
timer.

Checked: the reference outputs are byte-identical to those before the change for seeds 1 to 5
under all seven flaw settings, 35 comparisons
([`outputs.py`](../../bench/results/flush-timers/outputs.py),
[`outputs-before.txt`](../../bench/results/flush-timers/outputs-before.txt),
[`outputs-after.txt`](../../bench/results/flush-timers/outputs-after.txt)). A property test, for
every flaw setting, compares a 1 ms grid, which is one timer per event as before, with a 1-hour and
a 24-hour grid: once with every event fed before any timer fires, as the reference runs them, and
once under a watermark that moves with the arrivals and fires timers between events, as the job
runs them.

## Cost

- State lives up to an hour longer: an account is cleared at the first slot at or after its last
  cleanup time, not at that time.
- None in timers: a long-running job keeps about 25 cleanup timers per account at a time (24 hours
  of slots and one more, a few more for events accepted with a future skew), where it kept one per
  event of the last day.

## Measured after the change

When this decision was made, the effect on the end-of-production checkpoint was predicted from
the count, not measured. The three-machine soak was then re-run on the same machine sizes with the
same three seeds ([docs/multihost-soak.md](../multihost-soak.md), attempt 3). All three runs
passed, with ten restores each and no checkpoint expired. From the broker's transaction log
([`stall.py`](../../bench/results/barrier-stall/stall.py),
[`before.txt`](../../bench/results/barrier-stall/before.txt),
[`after.txt`](../../bench/results/barrier-stall/after.txt)), the `account` subtasks held the
`decisions` barrier at the end of production for 7.3 to 9.3 s. Before, they held it for 120 and
124 s, and in the failed seed until the checkpoint expired. That is what about 1,380 timers per
subtask take at the 5 to 6 ms each inferred above. The drop, about 6 ms for each timer removed,
fits the same rate. No thread dump was taken, so the rate is still a quotient of a wait and a
count. But the change touched only the cleanup timers' timestamps and the flush heartbeat's lead,
and the wait changed in proportion to the number of timers.

A shorter stall of 30 to 36 s about two and a half minutes before the end is the same before and
after the change, so it is not these timers; what it is was not established.

## What this does not fix

- A watermark jump still fires every processing timer it passes. A large backlog is still a burst
  that a barrier waits behind (ADR 0012's limit).
- The timers left for the flush now grow with the number of accounts, about 25 each, not with the
  number of events. A scenario with many more accounts would bring the burst back.

## Rejected alternatives

- **A longer checkpoint timeout.** ADR 0011 keeps the interval plus the timeout at or under half
  the 300 s transaction timeout, so the timeout can grow by about 28 s. The wait grows with the
  number of events in the last day.
- **Tolerating a failed checkpoint.** Rejected in ADR 0012: the job would carry on with
  transactions close to expiry.
- **A flush heartbeat that stops short of the cleanup timers.** It would hide the burst in the
  tests, leave the state of a replay uncleaned, and leave a production watermark jump to fire one
  timer per event.
- **Larger Python bundles.** They lose timers on restore (ADR 0010).
- **One cleanup timer per account, tracked in its state.** The same bound, with a new state field
  and a codec change; the grid needs neither.
- **A harness that waits longer before it declares a stall.** The job does not recover by itself:
  each restore goes back to before the flush and meets the same wait.
