# The kill-and-compare soak on three machines

Every other kill-and-compare run (the `three-kills` CI leg, the weekly soak, local runs) puts the
broker, the Flink cluster and the harness on one Docker host, so every source read, every
transactional write and every commit is a loopback call. This run puts them on three machines,
with a real network between the job and the broker and between the harness and both. It is the
weekly soak's test in every other respect.

The protocol below was committed before any run. Results are added after the runs, in a later
commit, without changing the protocol.

## Protocol

### Machines

Three DigitalOcean Droplets in region sfo2, Ubuntu 24.04, Docker 29.1.3, Compose 2.40.3, talking
over the region's private network:

| Machine | Size | Runs |
| --- | --- | --- |
| broker | c-2: 2 dedicated vCPUs, 4 GB | Kafka 4.2.2, one broker, as in `compose.yaml` (768 MB heap) |
| flink | c-4: 4 dedicated vCPUs, 8 GB | the JobManager and the TaskManager (4 slots, 3072 MB process), and the checkpoint volume they share |
| driver | c-2: 2 dedicated vCPUs, 4 GB | the harness: the producer, the kills, the reference and the comparison |

What crosses the network:

- **Job and broker:** the source's fetches, the writes of the four transactional sinks, their
  commits, and the job's start-up checks against the broker (run by `flink run` in the
  JobManager).
- **Driver and broker:** the paced production (30 records per second), the topic reset, and every
  `read_committed` and `read_uncommitted` read.
- **Driver and Flink:** the REST API (job state, restore count, watermarks), and Docker over SSH
  (`DOCKER_HOST=ssh://...`): the `docker kill` that SIGKILLs the TaskManager container, the
  `docker start` after it, and the `docker compose exec ... flink run` that submits the job.

What does not: the JobManager and the TaskManager share a machine, so their RPC and the checkpoint
storage (a local volume) are local.

### What is the same as the weekly soak, and what is not

- **Same:** the commit under test, checked out on all three machines (the script refuses to start
  otherwise); the Flink image, built from `docker/flink/Dockerfile` with the pins in
  `docker/versions.env`; every job setting; the harness code; and the command,
  `weir topics reset` followed by `weir run --seed SEED --kills 10 --timeout 3000`, on a stack
  started fresh for each run.
- **Different:** where the parts run. [`docker/multihost.yaml`](../docker/multihost.yaml)
  overrides the broker's advertised external listener, where the broker and the JobManager publish
  their ports (the private addresses), and the address the job uses to reach the broker, and
  nothing else; `tests/unit/test_ci_config.py` pins that. The machines have dedicated CPUs, where
  the GitHub runner's are shared.

[`scripts/multihost_soak.sh`](../scripts/multihost_soak.sh) runs the protocol on the driver and
writes the raw files.

### Seeds, kills and outputs

- **Seeds:** 38884665134, 99833358158 and 45524330438, in that order. They were drawn once with
  Python's `secrets.randbelow(10**11)` (the size of the run ids the weekly soak uses as seeds)
  before any run. None is dropped or replaced.
- **Kills:** ten per run, at counts of committed decisions drawn from the seed between a tenth and
  nine tenths of the expected total. At each, the TaskManager container is SIGKILLed and started
  again 3 s later, and the next point is armed only after the job has restored from a checkpoint
  ([testing](testing.md#kills)).
- **Outputs compared:** all four, `weir.decisions`, `weir.recon`, `weir.late` and `weir.dlq`, read
  `read_committed` on the driver and compared as sorted multisets of bytes with the reference's
  output for the same scenario, computed on the driver.

### Pass rule

A run passes when `weir run` exits 0, the weekly soak's rule: every one of the four outputs equals
the reference's, no committed `weir.late` record has the reason `behind_watermark`, and the job
restored from a checkpoint at least ten times. A run whose outputs stop short is still compared,
and fails. The soak passes when all three runs pass.

### What is recorded

For every run, whatever its outcome: the expected and committed count of each output, the restores
from a checkpoint, the uncommitted duplicate decisions, the duration, the job's checkpoint counts
and durations and its exception history from the REST API, and the logs of the broker, the
JobManager and the TaskManager. For the machines: CPUs, memory, kernel, Docker versions, and the
round-trip times between them (20 pings each way the traffic flows).

### What counts as a run, and what happens if one fails

- A run starts when the harness submits the job. A failure before that (provisioning, the image
  build, a stack that does not start) is not a run: it is fixed and noted here, and the same seed
  then runs.
- A run that fails is a result. It stays in the table with its logs, and its root cause is found
  and written here. A run after a fix is a new row, labelled as one, and does not replace the
  failed row.
- Before the first run only connectivity is checked: each machine is reachable, the broker answers
  a topic reset, the REST API answers, and `docker` reaches the Flink machine's daemon over SSH. No
  scenario is replayed before this protocol is committed.

### What this does not test

The limits in [testing](testing.md#what-the-tests-do-not-cover) still apply: one broker, only the
TaskManager is killed, no JobManager failures or network partitions. The JobManager and the
TaskManager share a machine, so checkpoints go to a local volume, not to shared storage. The
network is one region's private network, not a WAN, and nothing delays, drops or reorders packets
on it.

## Attempts

### 1: 2026-12-09, interrupted, no outcome

The three machines were set up from commit 4ba87cd and passed the checks the protocol allows
before a run: the broker listened on its private address and on loopback only; the driver
recreated the topics across the network (five pings to the broker, 0.81 ms on average); and the
driver reached the JobManager's REST API and, over SSH, the Flink machine's Docker daemon, which ran
only the JobManager and the TaskManager. The first seed, 38884665134, started at 09:11:38 UTC.
Before it finished, the provider took the machines offline, and the run's files, which were on the
driver, were lost with it. No run reached an outcome, so this attempt has no result, pass or fail.
The next attempt runs the same three seeds in the same order.

### 2: 2026-12-13, two runs pass, one fails

Commit c879eea (the harness and job code are those of 4ba87cd) on all three machines, which had
Intel Xeon Platinum 8168 CPUs at 2.70 GHz and Linux 6.8.0-149; the Flink image was built on the
Flink machine in 2 min 34 s. Round trips over the private network, 20 pings each, average and
maximum: driver to broker 0.61 and 1.54 ms, driver to Flink 0.63 and 1.65 ms, Flink to broker
0.84 and 3.58 ms. The raw files are in
[`bench/results/do-sfo2-3host-soak`](../bench/results/do-sfo2-3host-soak): `machines.txt`, and
for each seed `run.txt` (the harness's output), `checkpoints.json`, `exceptions.json`,
`stack.txt` and the gzipped logs.

| Seed | Result | `decisions` committed / expected | `recon` | `late` | `dlq` | Restores | Uncommitted duplicate decisions | Duration | Checkpoints completed / failed | Slowest completed checkpoint |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 38884665134 | pass | 23151 / 23151 | 24544 / 24544 | 673 / 673 | 546 / 546 | 10 | 1241 | 1804 s | 692 / 58 | 112.6 s |
| 99833358158 | pass | 24226 / 24226 | 25588 / 25588 | 717 / 717 | 558 / 558 | 10 | 842 | 1874 s | 747 / 77 | 114.7 s |
| 45524330438 | **fail** | 24224 / 24225 | 25555 / 25556 | 729 / 729 | 562 / 562 | 11 | 505 | 1925 s | 660 / 89 | 37.5 s |

No run had a committed `weir.late` record with the reason `behind_watermark`. The failed run's
comparison found two records missing and none unexpected: the decision for `evt-0042321` and the
`unsettled` reconciliation of the same authorization, `pay-0042321`. Every record the job did
commit equals the reference's.

#### Why seed 45524330438 failed

The broker logs each transactional id the sinks initialize, and the sinks name a transaction
after the checkpoint it belongs to, so the log shows when each sink subtask passed each barrier.
In all three runs, the checkpoint taken when production ended was the slowest of the run, and it
was held up by the `account` operator, which is chained with the `weir.decisions` sink: the
sources acknowledged it, and every sink waited about two minutes for the barrier to come through
`account`. In the failed run, `account`'s first subtask passed the barrier after 115 s and its
second had not passed it when the checkpoint expired.

| Seed | Checkpoint at the end of production | Time to pass its barrier |
| --- | --- | --- |
| 38884665134 | 653, about 05:48 UTC | 113 s |
| 99833358158 | 723, about 06:20 UTC | 115 s |
| 45524330438 | 714, 06:53:47 UTC | over 120 s: expired |

The checkpoint timeout is 120 s, and no failed checkpoint is tolerated
([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)). The first two runs
passed with 5 to 7 s to spare. In the third, the sequence was:

1. 06:53:47: checkpoint 713 completes in 4 s. After it, the committed counts do not grow again.
2. Checkpoint 714 starts at once. The two sources acknowledge it, and `account`'s first subtask
   at 06:55:42; nothing else does, and the TaskManager logs nothing in between.
3. 06:55:47: checkpoint 714 expires. With no failure tolerated, the job fails over (the eleventh
   restore) and restores checkpoint 713, from before the end of production.
4. 06:55:53: checkpoint 715 starts. It has to get through the same end of the input, and 64 s
   later two of its ten subtasks have acknowledged.
5. 06:56:58: the harness stops, because the committed counts have not grown for 180 s, and
   compares what is committed.

So the failure is one of progress, not of exactly-once delivery: the two records belonged to a
transaction whose checkpoint never completed before the harness stopped waiting. Nothing was lost
from a committed transaction and nothing was committed twice. But the job, as configured, did not
recover by itself either: each restore went back to before the end of production, and getting
through it took about as long as the timeout.

Not established: what the `account` operator spends those two minutes on; nothing in the logs
says. A thread dump of the TaskManager
and the per-subtask checkpoint details, taken while that checkpoint is in flight, would show it;
the script took neither. Nor is it known whether the network is a factor: the single-host runs on
GitHub's runners have not recorded how long their end-of-production checkpoint takes, so there is
no figure to compare. These machines' cores (Xeon 8168, 2017) are slower per thread than a
current runner's, and a run on one host on the same machine type would separate the two.

No fix is part of this change. The choices (a longer checkpoint timeout, which ADR 0011 ties to
the transaction timeout; tolerating a failed checkpoint; a harness that waits longer than one
failover and one checkpoint timeout before it declares a stall; or finding and removing the two
minutes) each need that measurement first. The follow-up is
[issue #10](https://github.com/jason-te-sde/weir/issues/10).

#### Later: what the two minutes were

Added after attempt 2; the text above is unchanged. The most likely answer, inferred from a count
and the waits it matches, is that the `account` operator was firing its cleanup timers. Every
accepted event registers one 24 hours and 1 ms after its event time, longer than the replay, so the
final flush heartbeat moved the watermark past all of them at once: about 40,000 in these seeds,
each a round trip to the Python worker, ahead of the barrier. No thread dump was taken to confirm
it.
[ADR 0013](design/0013-cleanup-timers-on-an-hourly-grid.md) has the counts and the reasoning, and
rounds those timers up to an hourly grid, which leaves about 2,760 for the flush in these seeds.
The time is an inference from the counts; how long the end-of-production checkpoint takes with the
change, on these machines, is for a re-run to show.

### 3: 2026-12-19, after the fix: three runs pass

A run after a fix, so these are new rows; attempt 2's stay as they are. Commit 0bf8284 on all three
machines: the merge of the change in ADR 0013, the only code that differs from attempt 2's c879eea
(the Dockerfiles, the compose files and the lockfile are the same). The machine sizes, the region
and the seeds are attempt 2's. The CPUs were the same model; the kernel was Linux 6.8.0-155, because
the Ubuntu 24.04 image attempt 2 used had been retired and its successor was used. Docker came from
Docker's own package repository this time, 29.10.2 with Compose 5.8.1, where the protocol and
attempt 2 have Docker 29.1.3 with Ubuntu's Compose 2.40.3. That is a deviation from the protocol:
the images are built from the same files, and the engine that runs them is newer. The Flink image
was built on the Flink machine in 2 min 40 s. Round trips over the private network, 20 pings each,
average and maximum: driver to broker 0.62 and 1.72 ms, driver to Flink 0.61 and 1.83 ms, Flink to
broker 0.62 and 2.45 ms. The raw files are in
[`bench/results/do-sfo2-3host-soak-attempt-3`](../bench/results/do-sfo2-3host-soak-attempt-3), laid
out as attempt 2's, with [`setup.txt`](../bench/results/do-sfo2-3host-soak-attempt-3/setup.txt) for
what the set-up logged.

Before the first run the driver's set-up failed: apt was still running its first-boot update and
held the package lock. That is not a run under the protocol; the set-up now waits for apt to
finish, and the first seed then ran. The three runs took about 1 h 30 min together.

| Seed | Result | `decisions` committed / expected | `recon` | `late` | `dlq` | Restores | Uncommitted duplicate decisions | Duration | Checkpoints completed / failed | Slowest completed checkpoint |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 38884665134 | pass | 23151 / 23151 | 24544 / 24544 | 673 / 673 | 546 / 546 | 10 | 1029 | 1700 s | 645 / 50 | 29.4 s |
| 99833358158 | pass | 24226 / 24226 | 25588 / 25588 | 717 / 717 | 558 / 558 | 10 | 993 | 1764 s | 680 / 78 | 29.2 s |
| 45524330438 | pass | 24225 / 24225 | 25556 / 25556 | 729 / 729 | 562 / 562 | 10 | 659 | 1761 s | 644 / 77 | 34.3 s |

No run had a committed `weir.late` record with the reason `behind_watermark`. No checkpoint
expired: the JobManager logs have no "expired before completing" line, where attempt 2's failed
run had three. Each run's exception history has ten entries, one for each kill. Attempt 2's failed
run had eleven, and the extra one was the job giving up on the expired checkpoint. The failed
checkpoints are the ones the kills interrupt: the JobManager logs them as not triggered because a
task was not running, or as failed because the TaskManager could not be reached.

#### The end-of-production checkpoint, before and after

[`stall.py`](../bench/results/barrier-stall/stall.py) reads two logs of each run. From the
broker's, it finds each stall of the `weir.decisions` sink, whose subtasks are chained with
`account`: a stretch in which the sink's barrier passes were more than 2.5 s apart, against the 2 s
interval, from the last pass on schedule to the pass that ends it. The barriers that queued behind a
stall then pass in a burst. From the JobManager's, it reads how long each checkpoint the last stall
held up took from trigger to completion, or that it expired. Its output for both attempts is in
[`before.txt`](../bench/results/barrier-stall/before.txt) and
[`after.txt`](../bench/results/barrier-stall/after.txt).

In every run the last stall holds up one checkpoint far longer than its neighbours. In attempt 2
those are the checkpoints named above as the end of production, 653, 723 and 714; in attempt 3 it
is one checkpoint in the same place. In the five runs that finished, the stall ends 21 to 24 s
before the run does. Where the two `account` subtasks differ, both are given.

| Seed | Attempt 2: end-of-production checkpoint | Attempt 2: last stall | Attempt 3: end-of-production checkpoint | Attempt 3: last stall |
| --- | --- | --- | --- | --- |
| 38884665134 | 653: 112.6 s | 119.7 s | 649: 5.5 s | 7.3 and 7.5 s |
| 99833358158 | 723: 114.7 s | 124.2 and 124.3 s | 712: 7.3 s | 9.0 and 9.3 s |
| 45524330438 | 714: expired at 120 s | 132 s, ended by the failover | 669: 7.1 s | 8.8 and 9.0 s |

The two figures measure the same wait from different ends: the checkpoint from its trigger, the
stall from the barrier pass before it. In attempt 3, where the last stall held up one checkpoint,
the stall is 1.7 to 2.0 s longer, about one interval; in attempt 2 it also takes in the slower
checkpoints just before. ADR 0013's counts gave an expectation of about 7 to 8 s: about 2,760 timers
left for the flush, half on each subtask, at the 5 to 6 ms per timer inferred from attempt 2, which
is 6.9 to 8.3 s. The checkpoints took 5.5 to 7.3 s and the stalls 7.3 to 9.3 s. The expectation lies
within that span; in seed 99833358158 the stall is slightly above it. Dividing the drop by the
timers the grid removed gives about 6 ms again, but that only restates attempt 2's rate, since
nearly all of the old wait is gone. Neither figure measures one timer: no thread dump was taken this
time either.

The stall before the last one starts 2 min 20 s to 2 min 26 s earlier and lasts 30 to 36 s in all
six runs: 30.0, 34.1 and 34.4 s in attempt 2; 34.3, 33.8, and 36.2 and 36.3 s in attempt 3. The fix
did not change it, so it is not the flush's cleanup timers. That it stayed the same also suggests
the machines behaved alike despite the newer Docker engine and kernel. It is not a restore either:
each run's last restore was at least 2.8 minutes before it. What it is was not established. It
leaves more than 80 s of the 120 s timeout.

So attempt 2's failure does not recur in these three runs. The end-of-production checkpoint now
completes with more than 110 s of the timeout to spare, where it had 5 to 7 s, or none. Three runs
are a small sample, and the cause is still an inference, now one that a change to the timers moved
as predicted. One limit stays: the timers left for the flush now grow with the number of accounts,
not with the number of events: about 7 per account in these six-hour seeds, and up to about 25 in a
job that runs for days (ADR 0013).
