import os

from confluent_kafka.admin import AdminClient, ConfigResource  # type: ignore[attr-defined]
from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import ByteArraySchema
from pyflink.datastream import DataStream, OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)

from weir.core.config import Config, Flaw
from weir.flink.functions import (
    TAG_DLQ,
    TAG_FORWARD,
    TAG_LATE,
    AccountFunction,
    ReconFunction,
    ValidateFunction,
    account_key,
    auth_key,
)
from weir.flink.guards import check_source_parallelism, check_transaction_timeout

EVENTS_TOPIC = "weir.events"
PYTHON = "/opt/venv/bin/python"
DEFAULT_BOOTSTRAP = "kafka:9092"
DEFAULT_TXN_TIMEOUT_MS = 300_000


def _bytes() -> object:
    return Types.PRIMITIVE_ARRAY(Types.BYTE())


def _tag(name: str) -> OutputTag:
    return OutputTag(name, _bytes())


def _broker_limits(bootstrap: str) -> tuple[int, int]:
    """The partition count of the input topic and the broker's transaction.max.timeout.ms."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(EVENTS_TOPIC, timeout=15)
    topic = metadata.topics.get(EVENTS_TOPIC)
    if topic is None or topic.error is not None or not topic.partitions:
        raise SystemExit(f"topic {EVENTS_TOPIC} does not exist on {bootstrap}")
    broker_id = str(next(iter(metadata.brokers)))
    resource = ConfigResource(ConfigResource.Type.BROKER, broker_id)
    entries = admin.describe_configs([resource])[resource].result()
    return len(topic.partitions), int(entries["transaction.max.timeout.ms"].value)


def _sink(bootstrap: str, topic: str, cfg: Config, timeout_ms: int) -> KafkaSink:
    builder = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(ByteArraySchema())
            .build()
        )
    )
    if cfg.flaw is Flaw.AT_LEAST_ONCE_SINK:
        builder = builder.set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    else:
        builder = builder.set_delivery_guarantee(
            DeliveryGuarantee.EXACTLY_ONCE
        ).set_transactional_id_prefix(f"weir-{topic.removeprefix('weir.')}")
    return builder.set_property("transaction.timeout.ms", str(timeout_ms)).build()


def _attach_sink(stream: DataStream, name: str, bootstrap: str, cfg: Config, timeout: int) -> None:
    stream.sink_to(_sink(bootstrap, f"weir.{name}", cfg, timeout)).name(f"sink-{name}").uid(
        f"sink-{name}"
    )


def main() -> None:
    cfg = Config.from_env(os.environ)
    bootstrap = os.environ.get("WEIR_BOOTSTRAP", DEFAULT_BOOTSTRAP)
    timeout_ms = int(os.environ.get("WEIR_TXN_TIMEOUT_MS", str(DEFAULT_TXN_TIMEOUT_MS)))

    conf = Configuration()
    conf.set_string("python.client.executable", PYTHON)
    conf.set_string("python.executable", PYTHON)
    conf.set_string("state.backend.type", "rocksdb")
    conf.set_string("execution.checkpointing.incremental", "true")
    conf.set_string("execution.checkpointing.dir", "file:///checkpoints")
    conf.set_string("execution.checkpointing.interval", "2000 ms")
    conf.set_string("restart-strategy.type", "fixed-delay")
    conf.set_string("restart-strategy.fixed-delay.attempts", "1000")
    conf.set_string("restart-strategy.fixed-delay.delay", "2 s")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.configure(conf)

    partitions, broker_max = _broker_limits(bootstrap)
    check_source_parallelism(env.get_parallelism(), partitions, EVENTS_TOPIC)
    check_transaction_timeout(timeout_ms, broker_max)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(EVENTS_TOPIC)
        .set_group_id("weir")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(ByteArraySchema())
        .build()
    )
    watermarks = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(cfg.allowed_lateness_ms)
    )
    raw = env.from_source(source, watermarks, "events", type_info=_bytes()).uid("source")

    # Tags passed to a function are pickled, which drops their Java type; the stream side
    # asks for its own instances of the same ids.
    validated = raw.process(ValidateFunction(cfg, _tag(TAG_DLQ)), output_type=_bytes())
    validated = validated.name("validate").uid("validate")

    account_tags = {name: _tag(name) for name in (TAG_LATE, TAG_DLQ, TAG_FORWARD)}
    accounts = (
        validated.key_by(account_key, key_type=Types.STRING())
        .process(AccountFunction(cfg, account_tags), output_type=_bytes())
        .name("account")
        .uid("account")
    )

    recon_tags = {name: _tag(name) for name in (TAG_LATE, TAG_DLQ)}
    recon = (
        accounts.get_side_output(_tag(TAG_FORWARD))
        .key_by(auth_key, key_type=Types.STRING())
        .process(ReconFunction(cfg, recon_tags), output_type=_bytes())
        .name("recon")
        .uid("recon")
    )

    late = accounts.get_side_output(_tag(TAG_LATE)).union(recon.get_side_output(_tag(TAG_LATE)))
    dlq = validated.get_side_output(_tag(TAG_DLQ)).union(
        accounts.get_side_output(_tag(TAG_DLQ)), recon.get_side_output(_tag(TAG_DLQ))
    )
    _attach_sink(accounts, "decisions", bootstrap, cfg, timeout_ms)
    _attach_sink(recon, "recon", bootstrap, cfg, timeout_ms)
    _attach_sink(late, "late", bootstrap, cfg, timeout_ms)
    _attach_sink(dlq, "dlq", bootstrap, cfg, timeout_ms)

    env.execute("weir")


if __name__ == "__main__":
    main()
