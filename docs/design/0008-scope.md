# 0008: What weir does not do

weir is a pipeline that is meant to be believed, not a platform. Each exclusion below is a cost
accepted to keep the claims testable.

| Not done | Why | What it costs |
| --- | --- | --- |
| Avro and a schema registry | One more service, for format evolution a one-version project does not use (ADR 0004). | Larger messages; no compatibility checking. |
| Several brokers, replicas, partition reassignment | One broker is enough to test transaction semantics; replica faults are not the thesis. | Nothing is said about broker failure or replication. |
| Kubernetes, the Flink operator | Compose is enough to run it; deployment is a different problem. | No statement about running on a cluster. |
| Real AWS | No account, no cost; SNS and SQS are simulated by moto (ADR 0005). | Delivery logic is proven against a simulator only. |
| LocalStack | Its community image needed an account token when this was decided (ADR 0005). | None for the features used here. |
| A machine-learning model | Rules are enough to show a feature pipeline; training and serving is another project. | The decisions are rules, not scores. |
| Flink SQL or the Table API | State and timers stay explicit (ADR 0009). | More code than a SQL query for the same windows. |
| Savepoint upgrades and state schema evolution | Worth doing, and would double the scope. | A new job version cannot be started from an old state; docs/testing.md lists it as not covered. |
| Exactly-once into SNS | SNS cannot do it; the bridge is at-least-once with an idempotent consumer (ADR 0007). | Duplicates reach the queue. |
| JobManager high availability | The kill tests stop the TaskManager only. | A JobManager failure is not tested. |
| Running with PyFlink's default bundles | They lose events on restore (ADR 0010). | Throughput is a fraction of what the same job would reach with them. |
| Hot-key mitigation | A key's state is one blob (ADR 0003). | A much hotter key than the scenario's would slow its operator. |
