# 0005: moto simulates SNS and SQS

## Context

The alert path publishes to an SNS topic that fans out to an SQS queue. The project does not use
real AWS: no account, no cost, nothing to leak. Something local has to answer the SNS and SQS APIs.

## Decision

- `motoserver/moto` (pinned in `docker/versions.env`), MIT licensed, no account. `compose.yaml`
  runs it on host port 5050 (macOS reserves 5000 for AirPlay Receiver; `WEIR_MOTO_PORT` moves it).
- The code talks to it through boto3 with a configurable endpoint (`WEIR_MOTO_ENDPOINT`) and fixed
  placeholder credentials, never the default AWS credential chain.

## Consequences

- The tests do not need an account or a token.
- moto is a simulator. Its semantics are those of moto, not of AWS: the tests prove the delivery
  logic (at-least-once publish, idempotent consume) against moto, and say nothing about AWS limits,
  throttling, retention or latency. One difference showed up in practice: moto's SQS send time grows
  with queue depth, which is why the alerts test runs a five-account scenario (docs/testing.md).
- Moving to real AWS means changing the endpoint and credentials and re-checking the assumptions
  above.

## Rejected alternatives

- **LocalStack.** What the plan first named. When this was decided (November 2026) the community
  image needed an account and an auth token, and the project's rule is that a clean clone needs no
  account. Cost of rejecting it: LocalStack covers more services and mimics AWS more closely; none of
  that is needed for SNS and SQS here.
- **Real AWS.** Cost money and an account, and make CI depend on credentials.
- **Mock the client in unit tests only.** Tests of the delivery logic would then never see a
  network or a queue.
