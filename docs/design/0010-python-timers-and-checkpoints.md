# 0010: One element per Python bundle, and every timer registered on arrival

## Context

Each on-time event waits in keyed state (`pending`) until an event-time timer at its
`event_time` fires; the timer is the only thing that ever processes it. A checkpoint that holds
the event in state but not its timer therefore loses the event on restore: the source has
already passed its offset, so it is never replayed.

PyFlink 2.2 in process mode produces such checkpoints. Since FLINK-37084 (Flink 2.0.0, 1.19.2,
1.20.1) the Java operator receives the timers a Python function registers on a gRPC thread and
applies them later through the task mailbox (`TimerRegistrationAction`); pending ones are drained
only before the watermark advances (`AbstractPythonFunctionOperator.advanceWatermark`). At a
checkpoint barrier, `prepareSnapshotPreBarrier` finishes the open bundle, which writes the
bundle's state synchronously, and the snapshot is then taken in the same task-thread step, before
any mail runs. The timers registered by that last bundle are in no snapshot.

## Evidence

- Reproduction, default bundles (1000 elements, 1 s), one kill: 4 of 5 runs lost events (Task 5:
  2 events; seed 1: 798; seed 2: 6; seed 3: none; seed 1 on the HashMap backend: 392 or more, so
  the state backend is not the cause). No run without a kill ever differed.
- A temporary trace in the account operator logged every pending event whose `event_time` was
  at or behind the watermark when the operator processed an element, which cannot happen while
  every pending event has its timer. Seed 1: 798 such events after the restore from checkpoint 4,
  all processed in the 6 s before that checkpoint's barrier reached the operator (its alignment
  took 44 s), none replayed, and the timer of every one had fired before the kill, so each was
  registered after the snapshot. Every differing output record belongs to an affected account.
- With `python.fn-execution.bundle.size: 1` there is no open bundle at the barrier, and each
  element's timers reach the mailbox before the task takes its next input (the input loop yields
  to pending mail). With the trace on, five single-kill runs found no event without its timer
  after a restore (10,824 to 28,901 elements checked per run), and the crash test (seed 3, three
  kills) then passed three runs in a row.
- One-element bundles change a second thing: `advanceWatermark` re-drains and re-advances only
  while a bundle is unfinished, so a timer that `on_timer` registers at or behind the watermark
  fires at the next watermark, not in this one. In one run the recon deadline that `on_timer`
  registered while the final heartbeat jumped the watermark never fired (one `unsettled` record
  missing). The state machines now register every timer in `on_event`. Every processing, cleanup
  and expiry timer of an accepted event is then ahead of the watermark, because an accepted event's
  `event_time` is. The only timer that can be at or behind it is the dedup cleanup
  (`event_time + dedup_horizon_ms + 1`) the account registers for a late or `behind_watermark`
  event; it only cleans up state that no later decision reads. The reference outputs are
  byte-identical to before for seeds 1-5 under every flaw setting.
- Thread mode (no bundles, no asynchronous timers) was tried and dropped: the embedded interpreter
  does not see the venv, a task restart in the same JVM fails in pemja on JDK 17
  (`NoSuchFieldException: loadedLibraryNames`), and a `ValueState` of byte arrays fails on a missing
  value (`'NoneType' object is not iterable`).

## Decision

- `python.fn-execution.bundle.size: 1` (`weir.flink.settings`, pinned by a unit test).
- `account.on_timer` and `recon.on_timer` register no timers: `on_event` registers the processing
  timer and the timer that will clean up or expire the event. The test drivers fail any
  `on_timer` step that returns a timer, and the Flink functions refuse one.

## Cost

- Throughput: every element is a round trip to the Python worker. The cost of about three times
  is an inference from one pair of whole-run times, not a per-operator measurement: a seed-3 run
  with one kill took 468 s instead of 155 s; under backpressure an aligned checkpoint took up to 79 s, so the test
  harness waits 180 s without new committed output before it calls the watermark stalled.
- More timers: one cleanup timer per pending account event (the same timestamps as before, set
  earlier) and one expiry timer per recon event (a no-op when the event was matched). The cleanup
  timers left a seeded scenario's final flush about 40,000 timers to fire ahead of a checkpoint
  barrier; since [ADR 0013](0013-cleanup-timers-on-an-hourly-grid.md) they are rounded up to an
  hourly grid, so an account has at most one per hour.
- Revisit when PyFlink drains pending timer registrations in `prepareSnapshotPreBarrier`.
- Re-run the crash test on any Flink or PyFlink version bump. The fix rests on runtime details
  that no contract documents: when PyFlink applies timer registrations, that a bundle's close
  waits for its timer stream, and that the task runs queued mail before its next input. They were
  checked against the 2.2 sources and in runs, and a new version can change any of them.
