"""Environment parsing for every Dabba process.

`load_config()` turns environment variables (see CONTRACT.md "Environment contract")
into an immutable `Config`. Parsing never raises: a malformed value falls back to
its default and a warning is logged (without echoing secret values).

Topic and consumer-group names are always prefixed with TOPIC_PREFIX because the
Condense Kafka ACLs only allow `${TOPIC_PREFIX}.*`.
"""
from __future__ import annotations

import dataclasses
import logging
import os
from dataclasses import dataclass, field
from typing import Mapping, Optional

log = logging.getLogger("dabba.config")

ROLES = ("gen", "fleetstate", "dispatcher", "slaguard", "echo", "bridge")
_SECRET_KEYS = {"KAFKA_PASSWORD", "KAFKA_USERNAME", "INJECT_TOKEN"}


def _get(env: Mapping[str, str], key: str, default: str = "") -> str:
    val = env.get(key)
    if val is None:
        return default
    val = str(val).strip()
    return val if val != "" else default


def _warn_bad(key: str, raw: str, default) -> None:
    shown = "<hidden>" if key in _SECRET_KEYS else repr(raw)
    log.warning("ignoring invalid %s=%s, using default %r", key, shown, default)


def _int(env, key, default: int, lo: Optional[int] = None) -> int:
    raw = _get(env, key)
    if raw == "":
        return default
    try:
        val = int(float(raw))
        if lo is not None and val < lo:
            raise ValueError
        return val
    except ValueError:
        _warn_bad(key, raw, default)
        return default


def _float(env, key, default: float, lo: Optional[float] = None) -> float:
    raw = _get(env, key)
    if raw == "":
        return default
    try:
        val = float(raw)
        if val != val or (lo is not None and val < lo):  # NaN or below bound
            raise ValueError
        return val
    except ValueError:
        _warn_bad(key, raw, default)
        return default


def _bool(env, key, default: bool) -> bool:
    raw = _get(env, key).lower()
    if raw == "":
        return default
    if raw in ("1", "true", "yes", "y", "on"):
        return True
    if raw in ("0", "false", "no", "n", "off"):
        return False
    _warn_bad(key, raw, default)
    return default


def _list(env, key) -> list[str]:
    return [p.strip() for p in _get(env, key).split(",") if p.strip()]


@dataclass(frozen=True)
class Config:
    role: str = ""
    bus: str = "kafka"
    topic_prefix: str = "vidhi"
    kafka_brokers: tuple[str, ...] = ()
    kafka_security_protocol: str = "SASL_SSL"
    kafka_sasl_mechanism: str = "SCRAM-SHA-512"
    # Secrets are excluded from repr() so printing a Config never leaks them.
    kafka_username: str = field(default="", repr=False)
    kafka_password: str = field(default="", repr=False)
    kafka_ssl_check_hostname: bool = True
    kafka_ssl_cafile: str = ""
    group_id: str = ""
    in_topics: tuple[str, ...] = ()
    out_topics: tuple[str, ...] = ()
    seed: int = 42
    sim_speed: float = 4.0
    van_count: int = 8
    order_rate_per_min: float = 1.5
    scenario: str = "demo"
    scenario_loop_min: float = 12.0
    tick_ms: int = 1000
    log_level: str = "INFO"
    bridge_port: int = 8080
    inject_token: str = field(default="", repr=False)
    # Raw environment snapshot (secrets removed) for role-specific extras.
    env: Mapping[str, str] = field(default_factory=dict, repr=False, compare=False)

    # ---- naming helpers -------------------------------------------------
    def topic(self, name: str) -> str:
        """Short topic name -> full Kafka topic (`gps.raw` -> `vidhi.gps.raw`). Idempotent."""
        return prefixed(self.topic_prefix, name)

    def short_topic(self, full: str) -> str:
        """Full Kafka topic -> short name (inverse of `topic`)."""
        pre = f"{self.topic_prefix}." if self.topic_prefix else ""
        return full[len(pre):] if pre and full.startswith(pre) else full

    def group(self, suffix: Optional[str] = None) -> str:
        """Consumer group id. Default is KAFKA_GROUP_ID (already prefixed)."""
        if suffix is None:
            return self.group_id
        return prefixed(self.topic_prefix, suffix)

    def topics_in(self, default: list[str]) -> list[str]:
        """IN_TOPICS override if set, else the role default (short names)."""
        return list(self.in_topics) if self.in_topics else list(default)

    def topics_out(self, default: list[str]) -> list[str]:
        """OUT_TOPICS override if set, else the role default (short names)."""
        return list(self.out_topics) if self.out_topics else list(default)

    def get(self, key: str, default: str = "") -> str:
        """Read an extra (non-secret) env var captured at load time."""
        return _get(self.env, key, default)

    def for_role(self, role: str, **overrides) -> "Config":
        """Copy of this config for another role (used by scripts/dev_all.py).

        The group id is re-derived from the role unless given explicitly, and
        IN/OUT topic overrides are dropped so each role uses its own defaults.
        """
        values = dict(role=role, group_id=prefixed(self.topic_prefix, role),
                      in_topics=(), out_topics=())
        values.update(overrides)
        return dataclasses.replace(self, **values)


def prefixed(prefix: str, name: str) -> str:
    """Apply `prefix.` to name unless already present (or prefix is empty)."""
    name = (name or "").strip()
    if not prefix:
        return name
    pre = f"{prefix}."
    return name if name.startswith(pre) else pre + name


def load_config(env: Optional[Mapping[str, str]] = None) -> Config:
    """Build a Config from `env` (defaults to os.environ). Never raises."""
    env = dict(os.environ if env is None else env)
    prefix = _get(env, "TOPIC_PREFIX", "vidhi").rstrip(".")
    role = _get(env, "ROLE").lower()

    bus = _get(env, "BUS", "kafka").lower()
    if bus not in ("kafka", "memory"):
        _warn_bad("BUS", bus, "kafka")
        bus = "kafka"

    proto = _get(env, "KAFKA_SECURITY_PROTOCOL", "SASL_SSL").upper()
    if proto not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
        _warn_bad("KAFKA_SECURITY_PROTOCOL", proto, "SASL_SSL")
        proto = "SASL_SSL"
    mech = _get(env, "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512").upper()
    if mech not in ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"):
        _warn_bad("KAFKA_SASL_MECHANISM", mech, "SCRAM-SHA-512")
        mech = "SCRAM-SHA-512"

    group = prefixed(prefix, _get(env, "KAFKA_GROUP_ID", role or "app"))

    scenario = _get(env, "SCENARIO", "demo").lower()
    if scenario not in ("demo", "random"):
        _warn_bad("SCENARIO", scenario, "demo")
        scenario = "demo"

    # BRIDGE_PORT wins; hosting platforms commonly inject PORT instead.
    port_key = "BRIDGE_PORT" if _get(env, "BRIDGE_PORT") else "PORT"
    bridge_port = _int(env, port_key, 8080, lo=1)

    safe_env = {k: v for k, v in env.items() if k not in _SECRET_KEYS}
    return Config(
        role=role,
        bus=bus,
        topic_prefix=prefix,
        kafka_brokers=tuple(_list(env, "KAFKA_BROKERS")),
        kafka_security_protocol=proto,
        kafka_sasl_mechanism=mech,
        kafka_username=_get(env, "KAFKA_USERNAME"),
        kafka_password=_get(env, "KAFKA_PASSWORD"),
        kafka_ssl_check_hostname=_bool(env, "KAFKA_SSL_CHECK_HOSTNAME", True),
        kafka_ssl_cafile=_get(env, "KAFKA_SSL_CAFILE"),
        group_id=group,
        in_topics=tuple(_list(env, "IN_TOPICS")),
        out_topics=tuple(_list(env, "OUT_TOPICS")),
        seed=_int(env, "SEED", 42),
        sim_speed=_float(env, "SIM_SPEED", 4.0, lo=0.01),
        van_count=_int(env, "VAN_COUNT", 8, lo=1),
        order_rate_per_min=_float(env, "ORDER_RATE_PER_MIN", 1.5, lo=0.0),
        scenario=scenario,
        scenario_loop_min=_float(env, "SCENARIO_LOOP_MIN", 12.0, lo=0.5),
        tick_ms=_int(env, "TICK_MS", 1000, lo=10),
        log_level=_get(env, "LOG_LEVEL", "INFO").upper(),
        bridge_port=bridge_port,
        inject_token=_get(env, "INJECT_TOKEN"),
        env=safe_env,
    )


def setup_logging(level: str = "INFO") -> None:
    """Configure root logging once (idempotent, unknown level -> INFO)."""
    lvl = getattr(logging, str(level).upper(), logging.INFO)
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=lvl, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    root.setLevel(lvl)
    # kafka-python is chatty at INFO; keep its noise down.
    logging.getLogger("kafka").setLevel(max(lvl, logging.WARNING))
