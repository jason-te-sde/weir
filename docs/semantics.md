# Semantics

What the pipeline computes, exactly. Every rule here is implemented in `weir.core` (pure
functions, standard library only) and is run unchanged by the Flink job and by the reference
runtime. Constants are the defaults of `weir.core.config.Config`.

## Time

Each Kafka record on `weir.events` carries two times:

- the **arrival time**, the Kafka record timestamp, stamped by the ingest layer. Within a
  partition it never decreases;
- the **event time**, `event_time` in the payload, in epoch milliseconds.

An event is **late** if and only if `arrival_time - event_time > L`, where `L` is the allowed
lateness, 2000 ms (`WEIR_ALLOWED_LATENESS_MS`). The rule uses only the record, so it gives the same
answer on every run and after every crash. Watermarks are derived from arrival times, per
partition, as `max(arrival_time) - L - 1` (Flink's bounded out-of-orderness strategy on the
record timestamps). Why: [ADR 0001](design/0001-arrival-time-watermarks.md).

## From bytes to a decision

An event goes through five stages. The order is fixed.

### 1. Decode

`weir.core.decode.decode` checks, in this order, and the first failing check names the reason that
the record gets in `weir.dlq`:

| Order | Reason | Condition |
| --- | --- | --- |
| 1 | `null_value` | the Kafka value is null (see the note below) |
| 2 | `not_utf8` | the bytes are not valid UTF-8 |
| 3 | `malformed_json` | not JSON, an empty value, a duplicate key, or a non-finite number |
| 4 | `not_an_object` | JSON, but not an object |
| 5 | `unknown_type` | `type` is not `auth`, `settle` or `heartbeat` |
| 6 | `unsupported_schema_version` | `schema_version` is not the integer 1 |
| 7 | `missing_field` | a required field is absent |
| 8 | `wrong_type` | a field has the wrong type: a string field that is empty or not a string, a non-integer or boolean amount or time, a negative `event_time` |
| 9 | `bad_amount` | `amount_minor` is at most 0 or above 1,000,000,000 |
| 10 | `unsupported_currency` | `currency` is not `USD` |
| 11 | `implausible_event_time` | `event_time` is more than 300,000 ms (5 minutes) after the arrival time |

A heartbeat is accepted after step 6 and dropped: it produces no output. Authorizations require
`event_id`, `auth_id`, `account_id`, `merchant_id`, `currency`, `amount_minor` and `event_time`;
settlements are the same without `merchant_id`.

**Tombstones.** The Flink Kafka connector drops a record whose value is null in Java, before the
Python code runs, so `null_value` is produced by the decoder (and the reference) but never reaches
`weir.dlq` from the running job. Empty and non-UTF-8 values do reach Python and are rejected as
`malformed_json` and `not_utf8`. See [lessons](lessons.md).

### 2. Deduplicate

Within one account, the first arrival of an `event_id` is the valid one. Any later arrival goes to
`weir.dlq` with reason `duplicate`, whether it is identical or conflicting (a different amount, for
example). Only the first copy can reach features or reconciliation. A late event counts as seen, so
a later copy of it is a duplicate, not a second late event.

The set of seen ids of an account is trimmed once the watermark passes `event_time + 24 h` of
an entry (`dedup_horizon_ms`). A duplicate that arrives later than that is outside what the
generator produces; the pure core's unit tests cover it.

`event_id` is assumed to be unique across accounts. Deduplication is per account in the stream and
global in the batch, which agree under that assumption.

### 3. Lateness

After deduplication, an event with `arrival_time - event_time > L` goes to `weir.late` with reason
`late` and takes no further part: no features, no reconciliation, nothing in the history of its
account.

### 4. Order and process (account)

An on-time event waits in the account's state until the watermark reaches its `event_time`. The
timer then processes it. Events due at the same timestamp are processed in `event_id` order. In
other words, an account's events are processed in `(event_time, event_id)` order, whatever the
order of arrival.

### 5. Forward

Every on-time event that was processed (authorizations and settlements) is forwarded to the
reconciliation operator, keyed by `auth_id`. Late events, duplicates and rejected records are not.

## Why an on-time event is never behind the watermark

The operators route an event that is on time but arrives with `event_time <= watermark` to
`weir.late` with reason `behind_watermark`, and the integration tests assert that none exists.
That this never happens follows from the lateness rule.

Take an event `e` of partition `p` with arrival time `a` and event time `t`, and suppose it is on
time: `t >= a - L`.

1. Records of one partition are read in offset order and arrival times never decrease along it. The
   source's watermark for `p` at the moment `e` is emitted is computed from `e` and the records
   before it, so it is at most `a - L - 1`.
2. A source subtask's watermark is the minimum over its partitions, and every downstream operator's
   watermark is the minimum over its input channels. Taking a minimum can only lower the value, so
   the watermark that the account operator holds when `e` arrives is at most `a - L - 1`.
3. Hence `t >= a - L > a - L - 1 >= watermark`: `e` is ahead of the watermark and gets its timer.

A restore does not break this. Watermarks are not checkpointed and restart from the minimum, and
they only rise as records are read again, so after a restore they are lower than in an
uninterrupted run, which can only make the inequality easier to satisfy.

The reconciliation operator receives only on-time events, forwarded by the account operator when
its timer fires. At that point the account operator's own watermark has not yet been passed on: an
event's timer fires when the watermark reaches `t`, and the operator emits what the timer produces
before it forwards the watermark. Everything the reconciliation operator has received from the
account operator before `e` carries a watermark below `t`, so `e` is ahead of its watermark too.
This last step relies on that emit-before-forward ordering of Flink, which is why the check in
the reconciliation operator stays: a violation would show up as a `behind_watermark` record and
fail the test.

The proof assumes what the design promises about the ingest layer: arrival times are monotone per
partition. The harness checks that where it writes records to Kafka (`kafka_io.produce`): a record
whose arrival time is lower than an earlier record's in the same partition is refused with an error
that names the partition, the offset and both times. A real ingest layer must keep the promise
itself; the job does not check it.

## Features

For each on-time authorization `a` of an account, over the earlier authorizations of the same
account. An entry is earlier if its `(event_time, event_id)` is smaller than `a`'s, and it is in a
window if its `event_time` is greater than `a.event_time - window` (the window is open at its far
end and closed at `a`):

| Feature | Definition |
| --- | --- |
| `count_1h`, `sum_1h` | number and total amount (minor units) of earlier authorizations in the 1-hour window |
| `count_24h`, `sum_24h` | the same over 24 hours |
| `merchants_1h` | distinct merchants among earlier authorizations in the last hour, counting the current one |
| `ms_since_prev` | `a.event_time` minus the event time of the latest earlier authorization in the 24-hour window; `null` if there is none |

All values are integers.

## Rules and decisions

| Rule | Fires when |
| --- | --- |
| `velocity` | `count_1h >= 5` |
| `amount_spike` | `count_24h >= 3` and `amount_minor * count_24h > 5 * sum_24h` (the amount is more than five times the 24-hour mean, in integers) |
| `merchant_fanout` | `merchants_1h >= 5` |
| `hard_cap` | `amount_minor >= 500000` (5,000 USD) |

A decision is `decline` if `hard_cap` fired or at least two rules fired, `review` if exactly one
fired, and `approve` otherwise. The rules are listed in alphabetical order in the record.

## Reconciliation

Keyed by `auth_id`. The operator processes events in `(event_time, event_id)` order, like the
account operator. `settle_window` is 72 hours by default (`WEIR_SETTLE_WINDOW_MS`); the test
scenarios use 2 hours.

- An authorization sets the **deadline** `auth.event_time + settle_window`.
- The first settlement in order, with the authorization present, is `matched` if the amounts are
  equal and `amount_mismatch` otherwise. Later settlements of the same authorization are
  `extra_settlement`. A settlement exactly at the deadline still matches: the deadline timer runs
  after the events due at the same timestamp.
- When the deadline passes with no settlement, the authorization is `unsettled`, with the deadline
  as its event time.
- A settlement that arrives (in event-time order) before its authorization is held for
  `settle_window` after its own `event_time`. If the authorization comes in that time, the held
  settlement is claimed: the earliest in order matches, any others are `extra_settlement`. If
  not, it is emitted as `orphan_settlement` at `settle_window` after its `event_time`. A
  settlement that comes after the authorization's deadline has expired finds no authorization and
  is an orphan.
- A second authorization with an `auth_id` that is already open is `duplicate_auth`.

The batch recomputation states the same rules as a closed form: a settlement is eligible for an
authorization if its event time is within `settle_window` of the authorization's; the first
eligible one by `(event_time, event_id)` matches, the later ones are extra, any other settlement
is an orphan, and an authorization with no eligible settlement is unsettled.

## The batch comparison and its explanation rule

The PySpark backfill recomputes the outputs from the archive (ADR
[0006](design/0006-batch-reads-the-archive.md)) twice:

- **Late events excluded**, as the stream does: the batch must equal the stream exactly, record for
  record, on decisions and on reconciliation. The late records themselves must be byte-equal.
- **Late events included**, so they take part like any other event. The two now differ, and the
  report counts how many differences there are and how many of them are explained. The number of
  unexplained differences must be zero.

The explanation rule is exact:

- A **decision** that differs (present on both sides with different bytes) is explained if and
  only if the same account has a late authorization that precedes the decision in
  `(event_time, event_id)` order and whose `event_time` is greater than the decision's event time
  minus 24 hours. Features look back over 24 hours only (`ms_since_prev` included), so only such
  an authorization can change a decision. A decision that only the batch has is explained if and
  only if it is itself a late event. A decision that only the stream has is never explained.
- A **reconciliation** record that differs is explained if and only if its authorization or one of
  its settlements is a late event.

## Output schemas

Every output record is canonical JSON: keys sorted, no whitespace, UTF-8. Outputs are compared as
sorted multisets of those bytes. No record carries a partition, an offset, or the watermark at
arrival time, because none of them is deterministic.

### `weir.decisions`

| Field | Meaning |
| --- | --- |
| `event_id`, `auth_id`, `account_id`, `merchant_id` | identifiers of the authorization |
| `event_time`, `amount_minor` | the authorization's event time and amount |
| `features` | `count_1h`, `sum_1h`, `count_24h`, `sum_24h`, `merchants_1h`, `ms_since_prev` |
| `rules` | the rules that fired, sorted |
| `decision` | `approve`, `review` or `decline` |

### `weir.recon`

| Field | Meaning |
| --- | --- |
| `auth_id`, `account_id` | the authorization |
| `outcome` | `matched`, `amount_mismatch`, `unsettled`, `orphan_settlement`, `extra_settlement` or `duplicate_auth` |
| `auth_event_id`, `settle_event_id` | event ids, or `null` where there is none |
| `auth_amount_minor`, `settle_amount_minor` | amounts, or `null` |
| `event_time` | the time at which the outcome was decided |

### `weir.late`

`reason` (`late`, or `behind_watermark`, which must not occur), `arrival_time`, and `event`, the
event itself (`type`, `schema_version` and its fields, without the arrival time).

### `weir.dlq`

`reason` (the decode reasons above, or `duplicate`), `arrival_time`, `raw` and `raw_encoding`. For
a rejected record `raw` is the original text with `raw_encoding` `utf8`, or the bytes in base64 with
`base64` when they are not UTF-8. For a duplicate, `raw` is the canonical JSON of the event and
`raw_encoding` is `canonical`.
