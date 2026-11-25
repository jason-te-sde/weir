import json
from collections.abc import Iterator
from typing import Any

from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction, OutputTag, ProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueState, ValueStateDescriptor

from weir.core import account, recon
from weir.core.codec import (
    decode_account,
    decode_event,
    decode_recon,
    encode_account,
    encode_event,
    encode_recon,
)
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Heartbeat, Rejected
from weir.core.records import dlq_record
from weir.core.step import Emit

TAG_LATE = "late"
TAG_DLQ = "dlq"
TAG_FORWARD = "forward"


def account_key(value: bytes) -> str:
    return decode_event(bytes(value)).account_id


def auth_key(value: bytes) -> str:
    return decode_event(bytes(value)).auth_id


def _state_descriptor() -> ValueStateDescriptor:
    return ValueStateDescriptor("state", Types.PRIMITIVE_ARRAY(Types.BYTE()))


class ValidateFunction(ProcessFunction):
    """Decode raw Kafka values; heartbeats are dropped, rejections go to the dlq side output."""

    def __init__(self, cfg: Config, dlq_tag: OutputTag) -> None:
        self._cfg = cfg
        self._dlq_tag = dlq_tag

    def open(self, runtime_context: RuntimeContext) -> None:
        self._events = runtime_context.get_metrics_group().counter("events")

    def process_element(self, value: Any, ctx: ProcessFunction.Context) -> Iterator[Any]:
        raw = None if value is None else bytes(value)
        item = decode(raw, ctx.timestamp(), self._cfg)
        if isinstance(item, Heartbeat):
            return
        if isinstance(item, Rejected):
            yield self._dlq_tag, dlq_record(item)
            return
        self._events.inc()
        yield encode_event(item)


class _StatefulFunction(KeyedProcessFunction):
    main_topic = ""

    def __init__(self, cfg: Config, tags: dict[str, OutputTag]) -> None:
        self._cfg = cfg
        self._tags = tags

    def open(self, runtime_context: RuntimeContext) -> None:
        group = runtime_context.get_metrics_group()
        # Operational metric only: PyFlink publishes a counter after its first update, so a
        # zero count is absent over REST. Tests assert on the committed weir.late records.
        self._behind = group.counter("behind_watermark")
        self._processed = group.counter("processed")
        self._state: ValueState = runtime_context.get_state(_state_descriptor())

    @staticmethod
    def _refuse_timers(timestamp: int, timers: tuple[int, ...]) -> None:
        """PyFlink fires a timer that on_timer registers at or behind the watermark only at the
        next watermark, so every timer must come from on_event (docs/design/0010)."""
        if timers:
            raise RuntimeError(f"on_timer({timestamp}) registered timers {timers}")

    def _emit(self, emits: tuple[Emit, ...]) -> Iterator[Any]:
        for emit in emits:
            if emit.topic == "late" and json.loads(emit.payload)["reason"] == "behind_watermark":
                self._behind.inc()
            if emit.topic == self.main_topic:
                yield emit.payload
            else:
                yield self._tags[emit.topic], emit.payload


class AccountFunction(_StatefulFunction):
    main_topic = "decisions"

    def _apply(self, step: account.AccountStep, ctx: Any) -> Iterator[Any]:
        if step.state is None:
            self._state.clear()
        else:
            self._state.update(encode_account(step.state))
        for timestamp in step.timers:
            ctx.timer_service().register_event_time_timer(timestamp)
        yield from self._emit(step.emits)
        for event in step.forwards:
            yield self._tags[TAG_FORWARD], encode_event(event)

    def _current(self) -> account.AccountState | None:
        raw = self._state.value()
        return None if raw is None else decode_account(bytes(raw))

    def process_element(self, value: Any, ctx: KeyedProcessFunction.Context) -> Iterator[Any]:
        self._processed.inc()
        watermark = ctx.timer_service().current_watermark()
        step = account.on_event(self._current(), decode_event(bytes(value)), watermark, self._cfg)
        yield from self._apply(step, ctx)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext) -> Iterator[Any]:
        watermark = ctx.timer_service().current_watermark()
        step = account.on_timer(self._current(), timestamp, watermark, self._cfg)
        self._refuse_timers(timestamp, step.timers)
        yield from self._apply(step, ctx)


class ReconFunction(_StatefulFunction):
    main_topic = "recon"

    def _apply(self, step: recon.ReconStep, ctx: Any) -> Iterator[Any]:
        if step.state is None:
            self._state.clear()
        else:
            self._state.update(encode_recon(step.state))
        for timestamp in step.timers:
            ctx.timer_service().register_event_time_timer(timestamp)
        yield from self._emit(step.emits)

    def _current(self) -> recon.ReconState | None:
        raw = self._state.value()
        return None if raw is None else decode_recon(bytes(raw))

    def process_element(self, value: Any, ctx: KeyedProcessFunction.Context) -> Iterator[Any]:
        self._processed.inc()
        watermark = ctx.timer_service().current_watermark()
        step = recon.on_event(self._current(), decode_event(bytes(value)), watermark, self._cfg)
        yield from self._apply(step, ctx)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext) -> Iterator[Any]:
        watermark = ctx.timer_service().current_watermark()
        step = recon.on_timer(self._current(), timestamp, watermark, self._cfg)
        self._refuse_timers(timestamp, step.timers)
        yield from self._apply(step, ctx)
