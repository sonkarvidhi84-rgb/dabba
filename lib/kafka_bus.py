"""KafkaBus: kafka-python producer/consumer configured from the environment.

* SASL/TLS switches come from Config (KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_MECHANISM,
  KAFKA_USERNAME/PASSWORD, KAFKA_SSL_CHECK_HOSTNAME, optional KAFKA_SSL_CAFILE).
* Credentials are passed straight to kafka-python and are NEVER logged.
* `kafka` is imported lazily inside this module's functions, so importing lib.bus
  (memory mode, tests) works without kafka-python or a broker.
* Startup keeps retrying with capped exponential backoff instead of crashing,
  so a container started before the broker is reachable recovers on its own.
"""
from __future__ import annotations

import json
import logging
import ssl
import threading
from typing import Optional

from lib.bus import MAX_BATCH, Bus, Message, Subscription
from lib.config import Config

log = logging.getLogger("dabba.kafka")

CONNECT_BACKOFF_START_S = 1.0
CONNECT_BACKOFF_MAX_S = 30.0


# ---- (de)serializers -------------------------------------------------------
def _serialize_value(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _serialize_key(key) -> Optional[bytes]:
    return None if key is None else str(key).encode("utf-8")


def _deserialize_value(raw: Optional[bytes]):
    """Bad JSON -> None (skipped by poll) instead of raising inside kafka-python."""
    if raw is None:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        log.warning("skipping malformed (non-JSON) record of %d bytes", len(raw))
        return None


def _deserialize_key(raw: Optional[bytes]) -> Optional[str]:
    if raw is None:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


# ---- connection settings ---------------------------------------------------
def connection_kwargs(cfg: Config) -> dict:
    """Common kwargs for KafkaProducer/KafkaConsumer. Contains secrets: never log it."""
    proto = cfg.kafka_security_protocol
    kw: dict = {
        "bootstrap_servers": list(cfg.kafka_brokers),
        "security_protocol": proto,
        "client_id": cfg.group(cfg.role or "app"),
        "reconnect_backoff_ms": 500,
        "reconnect_backoff_max_ms": 10_000,
        "request_timeout_ms": 30_000,
    }
    if proto in ("SSL", "SASL_SSL"):
        ctx = ssl.create_default_context(cafile=cfg.kafka_ssl_cafile or None)
        ctx.check_hostname = cfg.kafka_ssl_check_hostname
        kw["ssl_context"] = ctx
        kw["ssl_check_hostname"] = cfg.kafka_ssl_check_hostname
    if proto.startswith("SASL"):
        kw["sasl_mechanism"] = cfg.kafka_sasl_mechanism
        kw["sasl_plain_username"] = cfg.kafka_username
        kw["sasl_plain_password"] = cfg.kafka_password
    return kw


def describe_connection(cfg: Config) -> str:
    """Safe, credential-free summary for logs."""
    auth = (f"{cfg.kafka_sasl_mechanism} user={'set' if cfg.kafka_username else 'MISSING'}"
            if cfg.kafka_security_protocol.startswith("SASL") else "no-sasl")
    return (f"brokers={len(cfg.kafka_brokers)} protocol={cfg.kafka_security_protocol} "
            f"auth={auth} check_hostname={cfg.kafka_ssl_check_hostname}")


def _retry(what: str, factory, stop: threading.Event):
    """Call factory() until it succeeds (or stop is set), with capped backoff."""
    delay = CONNECT_BACKOFF_START_S
    while True:
        try:
            return factory()
        except Exception as exc:  # NoBrokersAvailable, auth errors, DNS ...
            # Exception text from kafka-python never contains the password.
            log.warning("%s failed (%s: %s); retrying in %.0fs",
                        what, type(exc).__name__, exc, delay)
            if stop.wait(delay):
                raise RuntimeError(f"{what} aborted") from exc
            delay = min(delay * 2, CONNECT_BACKOFF_MAX_S)


class _KafkaSubscription(Subscription):
    def __init__(self, consumer, cfg: Config) -> None:
        self._consumer = consumer
        self._cfg = cfg

    def poll(self, timeout_ms: int) -> list[Message]:
        records = self._consumer.poll(timeout_ms=max(0, int(timeout_ms)), max_records=MAX_BATCH)
        out: list[Message] = []
        for tp, recs in records.items():
            short = self._cfg.short_topic(tp.topic)
            for rec in recs:
                if isinstance(rec.value, dict):
                    out.append((short, rec.value))
        return out

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass


class KafkaBus(Bus):
    def __init__(self, cfg: Config) -> None:
        super().__init__()
        if not cfg.kafka_brokers:
            raise ValueError("BUS=kafka requires KAFKA_BROKERS (comma-separated host:port)")
        if cfg.kafka_security_protocol.startswith("SASL") and not (
                cfg.kafka_username and cfg.kafka_password):
            log.warning("SASL enabled but KAFKA_USERNAME/KAFKA_PASSWORD not set")
        self.cfg = cfg
        self._stop = threading.Event()
        self._producer = None
        self._lock = threading.Lock()
        self._send_errors = 0
        log.info("KafkaBus %s", describe_connection(cfg))

    # ---- producer ----------------------------------------------------------
    def _ensure_producer(self):
        with self._lock:
            if self._producer is None:
                from kafka import KafkaProducer

                kw = connection_kwargs(self.cfg)
                self._producer = _retry("kafka producer connect", lambda: KafkaProducer(
                    value_serializer=_serialize_value,
                    key_serializer=_serialize_key,
                    acks=1,
                    linger_ms=5,
                    retries=5,
                    retry_backoff_ms=300,
                    max_in_flight_requests_per_connection=1,  # keep per-key order on retry
                    **kw), self._stop)
                log.info("kafka producer connected")
            return self._producer

    def _on_send_error(self, exc) -> None:
        self._send_errors += 1
        if self._send_errors <= 5 or self._send_errors % 100 == 0:
            log.error("kafka send failed (%s: %s), total failures=%d",
                      type(exc).__name__, exc, self._send_errors)

    def publish(self, topic_name: str, key: str, value: dict) -> None:
        full = self.cfg.topic(topic_name)
        try:
            fut = self._ensure_producer().send(full, key=key, value=value)
            fut.add_errback(self._on_send_error)
        except (TypeError, ValueError) as exc:
            log.error("dropping unserializable message on %s key=%s: %s", topic_name, key, exc)
        except Exception as exc:  # buffer full, producer closed, ...
            self._on_send_error(exc)

    # ---- consumer ----------------------------------------------------------
    def subscribe(self, topic_names: list[str], group: str,
                  from_beginning: bool = False) -> Subscription:
        from kafka import KafkaConsumer

        fulls = [self.cfg.topic(t) for t in topic_names]
        group_id = self.cfg.group(group) if group else self.cfg.group_id
        kw = connection_kwargs(self.cfg)
        consumer = _retry("kafka consumer connect", lambda: KafkaConsumer(
            *fulls,
            group_id=group_id,
            auto_offset_reset="earliest" if from_beginning else "latest",
            enable_auto_commit=True,
            auto_commit_interval_ms=2000,
            value_deserializer=_deserialize_value,
            key_deserializer=_deserialize_key,
            max_poll_records=MAX_BATCH,
            session_timeout_ms=15_000,
            heartbeat_interval_ms=3_000,
            **kw), self._stop)
        log.info("kafka consumer group=%s topics=%s", group_id, fulls)
        sub = _KafkaSubscription(consumer, self.cfg)
        self._last_sub = sub
        return sub

    def flush(self) -> None:
        if self._producer is not None:
            try:
                self._producer.flush(timeout=10)
            except Exception as exc:
                log.warning("kafka flush failed: %s", exc)

    def close(self) -> None:
        self._stop.set()
        self.flush()
        if self._producer is not None:
            try:
                self._producer.close(timeout=5)
            except Exception:
                pass
            self._producer = None
        if self._last_sub is not None:
            self._last_sub.close()
