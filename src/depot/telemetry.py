"""Traces, metrics and logs in OpenTelemetry form.

They are sent over OTLP only when an OTEL_EXPORTER_OTLP_*ENDPOINT variable names
a collector. Log lines are always written to standard error too.

What is recorded here may leave the machine. Never pass content, a title, a
search, a written reason, a contact, an IP address, a token, an account id, a
raw URL, an SQL value or the message of an exception.

It can be lost and is not kept forever: who did what is recorded in PostgreSQL,
never only here.
"""

import logging
import os
import sys
import threading
import time
import traceback
import uuid
import weakref
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from importlib.metadata import version
from pathlib import Path

from opentelemetry import logs, metrics, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics import CallbackOptions, Observation
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import NonRecordingSpan, Span, SpanContext, SpanKind, StatusCode, TraceFlags
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from .domain.lines import ERROR, INFO, WARNING, say

Attributes = Mapping[str, str | int | float | bool]

PACKAGE = Path(__file__).resolve().parent
SEVERITY = {
    INFO: logs.SeverityNumber.INFO,
    WARNING: logs.SeverityNumber.WARN,
    ERROR: logs.SeverityNumber.ERROR,
}
CALL_SECONDS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
JOB_SECONDS = (0.1, 0.5, 1, 5, 10, 30, 60, 300, 900, 3600, 14400, 86400)
# A job can make millions of calls: past this many spans in one trace, only metrics count them.
MAX_CALL_SPANS = 500
# Every process that runs maintenance reports the same backlog. A value older than this is not reported.
BACKLOG_FRESH_SECONDS = 60.0

_tracer = trace.get_tracer("depot")
_meter = metrics.get_meter("depot")
_propagator = TraceContextTextMapPropagator()
_call_spans: ContextVar[list[int] | None] = ContextVar("depot_call_spans", default=None)
_pools: "weakref.WeakValueDictionary[str, object]" = weakref.WeakValueDictionary()
_backlog: dict[str, float] = {}
_backlog_at = 0.0
_maintenance_succeeded_at: float | None = None

_call_duration = _meter.create_histogram(
    "depot.call.duration",
    unit="s",
    description="Duration of calls to PostgreSQL, the segment store, and other servers.",
    explicit_bucket_boundaries_advisory=CALL_SECONDS,
)
_job_duration = _meter.create_histogram(
    "depot.job.duration",
    unit="s",
    description="Duration of background job runs, by kind and outcome.",
    explicit_bucket_boundaries_advisory=JOB_SECONDS,
)
_maintenance_duration = _meter.create_histogram(
    "depot.maintenance.duration",
    unit="s",
    description="Duration of maintenance passes, by outcome.",
    explicit_bucket_boundaries_advisory=JOB_SECONDS,
)
_job_restarts = _meter.create_counter(
    "depot.job.restarts", unit="{job}", description="Jobs queued again because their worker stopped renewing them."
)
_sign_ins = _meter.create_counter(
    "depot.sign_ins", unit="{attempt}", description="Sign-in attempts, by method and outcome."
)
_cache_reads = _meter.create_counter(
    "depot.content_cache.reads", unit="{part}", description="Content parts asked of the in-memory cache, by outcome."
)


# ---- Start and stop ----


class Telemetry:
    """The providers of one process, from start to close."""

    def __init__(self, role: str, providers: list):
        self.role = role
        self._providers = providers

    def close(self) -> None:
        """Send what is left, all signals at once so that an absent collector delays the stop only once."""
        log("depot stopped", {"depot.role": self.role})
        threads = [threading.Thread(target=provider.shutdown, daemon=True) for provider in self._providers]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + 5.0
        for thread in threads:
            thread.join(max(0.0, deadline - time.monotonic()))


def _sends(signal: str) -> bool:
    if os.environ.get(f"OTEL_{signal}_EXPORTER", "").strip().lower() == "none":
        return False
    return bool(
        os.environ.get(f"OTEL_EXPORTER_OTLP_{signal}_ENDPOINT") or os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
    )


def start(role: str) -> Telemetry:
    """Set up this process's traces, metrics and logs. Call it once, in the process that does the work."""
    handler = logging.StreamHandler()
    handler.setFormatter(LineFormatter())
    logging.basicConfig(level=logging.WARNING, handlers=[handler])

    attributes: dict[str, str] = {
        "service.version": version("wic-depot"),
        "service.instance.id": str(uuid.uuid4()),
        "depot.role": role,
    }
    resource = Resource.create(attributes)
    if resource.attributes.get("service.name", "").startswith("unknown_service"):
        resource = resource.merge(Resource({"service.name": "wic-depot"}))

    tracer_provider = TracerProvider(resource=resource, shutdown_on_exit=False)
    if _sends("TRACES"):
        tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(tracer_provider)
    providers: list = [tracer_provider]

    if _sends("METRICS"):
        reader = PeriodicExportingMetricReader(OTLPMetricExporter())
        meter_provider = MeterProvider(metric_readers=[reader], resource=resource, shutdown_on_exit=False)
        metrics.set_meter_provider(meter_provider)
        _observe()
        providers.append(meter_provider)

    if _sends("LOGS"):
        logger_provider = LoggerProvider(resource=resource, shutdown_on_exit=False)
        logger_provider.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
        logs.set_logger_provider(logger_provider)
        providers.append(logger_provider)

    log("depot started", {"depot.role": role, "service.version": attributes["service.version"]})
    return Telemetry(role, providers)


class LineFormatter(logging.Formatter):
    """Gives the lines of other libraries, written to the terminal only, the form of the depot's own."""

    converter = time.gmtime

    def __init__(self, *_args, **_kwargs):
        super().__init__("%(asctime)s %(levelname)s %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")


# ---- Logs ----


def error_type(error: BaseException) -> str:
    cls = type(error)
    return cls.__qualname__ if cls.__module__ == "builtins" else f"{cls.__module__}.{cls.__qualname__}"


def _error_place(error: BaseException) -> str:
    """The depot's own lines the error went through, outermost first."""
    places = []
    for frame in traceback.extract_tb(error.__traceback__):
        path = Path(frame.filename)
        if path.is_relative_to(PACKAGE):
            places.append(f"{path.relative_to(PACKAGE)}:{frame.lineno} {frame.name}")
    return " > ".join(places)


def log(message: str, attributes: Attributes | None = None, *, level: str = INFO, error: BaseException | None = None) -> None:
    """Record one event. The message is a fixed text: what varies goes in the attributes."""
    fields = dict(attributes or {})
    if error is not None:
        fields["exception.type"] = error_type(error)
        fields["depot.error.place"] = _error_place(error)
    logs.get_logger("depot").emit(
        timestamp=time.time_ns(),
        severity_number=SEVERITY[level],
        severity_text=level,
        body=message,
        attributes=fields,
    )
    shown = [f"{name.removeprefix('depot.')}={value}" for name, value in fields.items()]
    context = trace.get_current_span().get_span_context()
    if context.is_valid:
        shown.append(f"trace={trace.format_trace_id(context.trace_id)}")
    say(" ".join([message, *shown]), level, stream=sys.stderr)


# ---- Traces ----


def fail_span(span: Span, kind: str) -> None:
    span.set_attribute("error.type", kind)
    span.set_status(StatusCode.ERROR)


@contextmanager
def span(
    name: str,
    attributes: Attributes | None = None,
    *,
    kind: SpanKind = SpanKind.INTERNAL,
    parent: Context | None = None,
) -> Iterator[Span]:
    """Trace one operation. An exception marks it as failed by its type only."""
    budget = _call_spans.set([MAX_CALL_SPANS])
    try:
        with _tracer.start_as_current_span(
            name,
            context=parent,
            kind=kind,
            attributes=attributes,
            record_exception=False,
            set_status_on_exception=False,
        ) as current:
            try:
                yield current
            except Exception as error:
                fail_span(current, error_type(error))
                raise
    finally:
        _call_spans.reset(budget)


@contextmanager
def call(system: str, operation: str, name: str | None = None) -> Iterator[None]:
    """Time one call to another system, and trace it when it happens inside a traced operation."""
    attributes = {"depot.call.system": system, "depot.call.operation": operation}
    budget = _call_spans.get()
    current = None
    if budget is not None and budget[0] > 0 and trace.get_current_span().is_recording():
        budget[0] -= 1
        current = _tracer.start_span(f"{system} {name or operation}", kind=SpanKind.CLIENT, attributes=attributes)
    started = time.perf_counter()
    try:
        if current is None:
            yield
        else:
            with trace.use_span(current, record_exception=False, set_status_on_exception=False):
                yield
    except Exception as error:
        attributes["error.type"] = error_type(error)
        if current is not None:
            fail_span(current, attributes["error.type"])
        raise
    finally:
        _call_duration.record(time.perf_counter() - started, attributes)
        if current is not None:
            current.end()


def trace_context() -> str | None:
    """The current trace as a W3C traceparent, to continue it in another process."""
    carrier: dict[str, str] = {}
    _propagator.inject(carrier)
    return carrier.get("traceparent")


def continued(traceparent: str | None) -> Context:
    """The context that continues a trace, or an empty one that starts a new trace."""
    return _propagator.extract({"traceparent": traceparent} if traceparent else {}, context=Context())


def called_from(traceparent: str | None) -> Context:
    """The context that continues a caller's trace, recorded even when the caller asks that it is not."""
    caller = trace.get_current_span(continued(traceparent)).get_span_context()
    if not caller.is_valid:
        return Context()
    recorded = SpanContext(caller.trace_id, caller.span_id, is_remote=True, trace_flags=TraceFlags(TraceFlags.SAMPLED))
    return trace.set_span_in_context(NonRecordingSpan(recorded), Context())


# ---- Metrics ----


def job_ran(kind: str, outcome: str, seconds: float) -> None:
    _job_duration.record(seconds, {"depot.job.kind": kind, "depot.job.outcome": outcome})


def jobs_restarted(count: int) -> None:
    if count:
        _job_restarts.add(count)


def sign_in(method: str, outcome: str) -> None:
    _sign_ins.add(1, {"depot.sign_in.method": method, "depot.sign_in.outcome": outcome})


def cache_read(hits: int, misses: int) -> None:
    if hits:
        _cache_reads.add(hits, {"depot.content_cache.outcome": "hit"})
    if misses:
        _cache_reads.add(misses, {"depot.content_cache.outcome": "miss"})


def maintenance_ran(seconds: float, error: BaseException | None = None) -> None:
    global _maintenance_succeeded_at
    attributes = {"depot.maintenance.outcome": "done" if error is None else "failed"}
    if error is None:
        _maintenance_succeeded_at = time.time()
    else:
        attributes["error.type"] = error_type(error)
    _maintenance_duration.record(seconds, attributes)


def backlog_measured(backlog: Mapping[str, float]) -> None:
    """Keep the latest measure of the work that waits in PostgreSQL."""
    global _backlog, _backlog_at
    _backlog, _backlog_at = dict(backlog), time.monotonic()


def watch_pool(name: str, pool) -> None:
    """Report the connections of a psycopg pool for as long as it exists."""
    _pools[name] = pool


def _observe() -> None:
    def backlog(key: str):
        def read(_options: CallbackOptions) -> Iterable[Observation]:
            if key in _backlog and time.monotonic() - _backlog_at < BACKLOG_FRESH_SECONDS:
                yield Observation(_backlog[key])

        return [read]

    def maintenance(_options: CallbackOptions) -> Iterable[Observation]:
        if _maintenance_succeeded_at is not None:
            yield Observation(_maintenance_succeeded_at)

    def connections(_options: CallbackOptions) -> Iterable[Observation]:
        for name, pool in list(_pools.items()):
            stats = pool.get_stats()
            idle = stats.get("pool_available", 0)
            shared = {"db.client.connection.pool.name": name}
            yield Observation(idle, {**shared, "db.client.connection.state": "idle"})
            yield Observation(stats.get("pool_size", 0) - idle, {**shared, "db.client.connection.state": "used"})

    def waiting(_options: CallbackOptions) -> Iterable[Observation]:
        for name, pool in list(_pools.items()):
            yield Observation(pool.get_stats().get("requests_waiting", 0), {"db.client.connection.pool.name": name})

    def memory(_options: CallbackOptions) -> Iterable[Observation]:
        try:
            resident = int(Path("/proc/self/statm").read_text().split()[1])
        except OSError:
            return
        yield Observation(resident * os.sysconf("SC_PAGE_SIZE"))

    def processor(_options: CallbackOptions) -> Iterable[Observation]:
        times = os.times()
        yield Observation(times.user, {"cpu.mode": "user"})
        yield Observation(times.system, {"cpu.mode": "system"})

    gauge = _meter.create_observable_gauge
    shared_by_all = "Each process that runs maintenance reports it: read the maximum, not the sum."
    gauge("depot.jobs.queued", backlog("jobs_queued"), "{job}", f"Jobs that wait for a worker. {shared_by_all}")
    gauge(
        "depot.jobs.queued.oldest_age",
        backlog("jobs_oldest_seconds"),
        "s",
        f"Age of the oldest waiting job. {shared_by_all}",
    )
    gauge(
        "depot.erasures.unfinished",
        backlog("erasures_unfinished"),
        "{erasure}",
        f"Admitted erasures not yet carried out. {shared_by_all}",
    )
    gauge(
        "depot.erasures.unfinished.oldest_age",
        backlog("erasures_oldest_seconds"),
        "s",
        f"Time since the oldest unfinished erasure was admitted. {shared_by_all}",
    )
    gauge(
        "depot.changes.unnumbered.oldest_age",
        backlog("changes_oldest_seconds"),
        "s",
        f"Age of the oldest change without its commit number. {shared_by_all}",
    )
    gauge(
        "depot.maintenance.last_success",
        [maintenance],
        "s",
        "Unix time of this process's last complete maintenance pass. Read the maximum, not the sum.",
    )
    _meter.create_observable_up_down_counter(
        "db.client.connection.count", [connections], "{connection}", "Pooled PostgreSQL connections, by state."
    )
    _meter.create_observable_up_down_counter(
        "db.client.connection.pending_requests", [waiting], "{request}", "Requests that wait for a PostgreSQL connection."
    )
    _meter.create_observable_up_down_counter("process.memory.usage", [memory], "By", "Resident memory of the process.")
    _meter.create_observable_counter("process.cpu.time", [processor], "s", "Processor time used by the process.")
