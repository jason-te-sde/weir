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
