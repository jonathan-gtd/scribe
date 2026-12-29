"""Database writer for Scribe.

This module handles the asynchronous writing of data to the TimescaleDB database.
It implements an asyncio-based writer that buffers events and writes them in batches
to minimize database connection overhead and blocking.

NOTE: This version uses asyncpg directly (no SQLAlchemy) to avoid the greenlet
dependency which is not available on Python 3.14 / Alpine Linux (Home Assistant OS).
"""

import logging
import asyncio
import contextvars
from dataclasses import dataclass
import re
import ssl
import time
from pathlib import Path
from urllib.parse import urlsplit
from typing import Any
from collections import deque
import dataclasses
import json
import math
import uuid
from datetime import UTC, date, datetime as dt_datetime, timedelta
from decimal import Decimal

import asyncpg

from homeassistant.helpers.json import JSONEncoder
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.core import HomeAssistant

from .const import (
    DOMAIN,
    DEFAULT_BATCH_SIZE,
    DEFAULT_BUFFER_ON_FAILURE,
    DEFAULT_CHUNK_TIME_INTERVAL,
    DEFAULT_COMPRESS_AFTER,
    DEFAULT_DB_SCHEMA,
    DEFAULT_DB_SSL,
    DEFAULT_ENABLE_AREAS,
    DEFAULT_ENABLE_DEVICES,
    DEFAULT_ENABLE_INTEGRATIONS,
    DEFAULT_ENABLE_STATS_IO,
    DEFAULT_ENABLE_ROLLUPS,
    DEFAULT_QUERY_MAX_ROWS,
    DEFAULT_QUERY_TIMEOUT,
    DEFAULT_ENABLE_USERS,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_QUEUE_SIZE,
    DEFAULT_RECORD_EVENTS,
    DEFAULT_RECORD_STATE_CONTEXT,
    DEFAULT_RECORD_STATES,
    DEFAULT_RETENTION_EVENTS,
    DEFAULT_RETENTION_STATES,
    DEFAULT_TABLE_NAME_EVENTS,
    DEFAULT_TABLE_NAME_STATES,
)

_LOGGER = logging.getLogger(__name__)


def _create_ssl_context(
    ssl_root_cert=None, ssl_cert_file=None, ssl_key_file=None
) -> tuple[ssl.SSLContext, list[str]]:
    """Create and configure SSL context in executor thread.

    asyncpg calls ssl.load_cert_chain() synchronously when establishing SSL connections.
    By creating the SSLContext here (in an executor thread) and passing it to asyncpg,
    we avoid blocking Home Assistant's event loop.

    This function must be run via hass.async_add_executor_job().

    Returns:
        (context, problems) — `problems` lists what was configured but could
        not be applied, so the caller can say so instead of connecting with
        less protection than the user asked for.
    """
    _LOGGER.debug(
        "[writer._create_ssl_context] Creating SSL context in executor thread..."
    )

    problems: list[str] = []
    ssl_context = ssl.create_default_context()

    try:
        ssl_context.load_default_certs()
        _LOGGER.debug("[writer._create_ssl_context] Loaded system CA certificates")
    except Exception as e:
        _LOGGER.warning(
            "[writer._create_ssl_context] Could not load system CA certificates: %s (%s) — continuing with built-in defaults",
            e,
            type(e).__name__,
        )

    # Client certificate (mutual TLS). Failing to load it does not stop the
    # connection — it just makes it an ordinary one, which is why it is
    # reported rather than logged: the server may well accept it, and nobody
    # would learn that the client authentication they configured is not
    # happening.
    if ssl_cert_file:
        if not Path(ssl_cert_file).exists():
            _LOGGER.warning(
                "[writer._create_ssl_context] SSL cert file configured but not found: %s — connection will proceed without client certificate",
                ssl_cert_file,
            )
            problems.append(f"client certificate not found: {ssl_cert_file}")
        else:
            try:
                _LOGGER.debug(
                    "[writer._create_ssl_context] Loading PostgreSQL client certificate from %s (key=%s)",
                    ssl_cert_file,
                    ssl_key_file,
                )
                ssl_context.load_cert_chain(ssl_cert_file, ssl_key_file)
            except Exception as e:
                _LOGGER.error(
                    "[writer._create_ssl_context] Could not load cert chain from %s (key=%s): %s (%s)",
                    ssl_cert_file,
                    ssl_key_file,
                    e,
                    type(e).__name__,
                    exc_info=True,
                )
                problems.append(
                    f"client certificate {ssl_cert_file} could not be loaded: "
                    f"{e} ({type(e).__name__})"
                )

    # CA certificate for verifying the server. Note that failing to load a
    # private CA does not disable verification — the system CAs above are still
    # in force — so the usual outcome is a connection that refuses to establish
    # at all, which is a much better failure than a silent one.
    if ssl_root_cert:
        if not Path(ssl_root_cert).exists():
            _LOGGER.warning(
                "[writer._create_ssl_context] SSL root cert configured but not found: %s — falling back to the system CA store",
                ssl_root_cert,
            )
            problems.append(f"CA certificate not found: {ssl_root_cert}")
        else:
            try:
                _LOGGER.debug(
                    "[writer._create_ssl_context] Loading CA certificate from %s",
                    ssl_root_cert,
                )
                ssl_context.load_verify_locations(ssl_root_cert)
            except Exception as e:
                _LOGGER.error(
                    "[writer._create_ssl_context] Could not load CA cert from %s: %s (%s)",
                    ssl_root_cert,
                    e,
                    type(e).__name__,
                    exc_info=True,
                )
                problems.append(
                    f"CA certificate {ssl_root_cert} could not be loaded: "
                    f"{e} ({type(e).__name__})"
                )

    _LOGGER.debug("[writer._create_ssl_context] SSL context created successfully")
    return ssl_context, problems


def _normalize_dsn(db_url: str) -> str:
    """Convert SQLAlchemy-style DSN to plain asyncpg DSN.

    asyncpg uses postgresql:// (or postgres://), not postgresql+asyncpg://.
    """
    return db_url.replace("postgresql+asyncpg://", "postgresql://")


def _safe_target(db_url: str) -> str:
    """Describe where a DSN points, with no chance of carrying its credentials.

    This ends up in logs and in Repairs cards, so it is built from the parsed
    host, port and database name rather than by slicing the URL — a split on
    '@' happens to be safe today but cannot be proven so, and one edit away
    from leaking a password.
    """
    try:
        parts = urlsplit(db_url)
        target = parts.hostname or "?"
        if parts.port:
            target = f"{target}:{parts.port}"
        database = parts.path.lstrip("/")
        return f"{target}/{database}" if database else target
    except Exception:
        return "?"


ISSUE_LEARN_MORE_URL = "https://github.com/jonathan-gtd/scribe#troubleshooting"

# Repairs issue ids. Fixed strings (not per-entity) so a recurring condition
# updates one entry and resolving it deletes that same entry.
ISSUE_DB_UNREACHABLE = "db_unreachable"
ISSUE_WRITE_FAILING = "write_failing"
ISSUE_BUFFER_FULL = "buffer_full"
ISSUE_DATA_DROPPED = "data_dropped"
ISSUE_NO_TIMESCALEDB = "no_timescaledb"
ISSUE_SCHEMA_FAILED = "schema_failed"
ISSUE_SSL_DEGRADED = "ssl_degraded"
ISSUE_VIEW_FAILED = "view_failed"
ISSUE_LEGACY_SCHEMA = "legacy_schema"
ISSUE_SCHEMA_UNAVAILABLE = "schema_unavailable"
ISSUE_ROLLUPS_FAILED = "rollups_failed"
# Per-table: states and events can degrade independently.
ISSUE_NO_HYPERTABLE = "no_hypertable_{table}"
ISSUE_NO_COMPRESSION = "no_compression_{table}"

# Last version able to convert a pre-3.0 database. Named in the log line and
# in the Repairs issue, so both stay right if it ever moves.
LEGACY_MIGRATION_VERSION = "3.8"
# Per-table: states and events carry their own retention setting, so each one
# reports (and retires) its own failure.
ISSUE_RETENTION_FAILED = "retention_failed_{table}"

# What COPY writes into states_raw, in order: every state's columns, then —
# with `record_state_context` — its context, named and typed as in `events`.
_STATE_COLUMNS = ("time", "metadata_id", "state", "value", "attributes")
STATE_CONTEXT_COLUMNS = ("context_id", "context_user_id", "context_parent_id")

# How long a statement run while the schema is built may wait for a lock.
# Every one of them is checked at each start, and most take an exclusive lock
# when they do run — behind a long reader (a backup, a report scanning
# states_raw) one used to wait for as long as that reader ran, holding Home
# Assistant's setup past its bootstrap timeout, which cancels the entry until
# the next restart (#122). A waiting exclusive lock also queues every new
# reader of the table behind it. Past this, the step gives up and the next
# start tries again.
STARTUP_LOCK_TIMEOUT = "10s"

# Set while `init_db` runs, read by the pool's `setup` hook: only the
# connections that build the schema get the bound, not the writes and queries
# that share the pool.
_BOUNDED_LOCK_WAIT: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "scribe_bounded_lock_wait", default=False
)


class _ProbeDone(Exception):
    """Raised to roll back a transaction opened only to look at something."""


def _is_lock_timeout(exc: BaseException) -> bool:
    """True when a statement gave up waiting for a lock (`lock_timeout`)."""
    return getattr(exc, "sqlstate", None) == "55P03"


# How many consecutive failed flushes before bothering the user: a single
# failure is a blip (a restart, a brief network drop) and self-heals.
WRITE_FAILURE_ISSUE_THRESHOLD = 3

# How long to wait between connection attempts while the database is down.
# Doubles from the first to the second, so a database that is merely slow to
# boot is picked up in seconds while one that is down for hours is left alone.
RECONNECT_MIN_DELAY = 5
RECONNECT_MAX_DELAY = 300

# What `scribe.query` is allowed to cost, unless the configuration says
# otherwise (`query_timeout`, `query_max_rows`). A query is written by a person
# and answered into Home Assistant's memory: without a ceiling on the time, one
# careless aggregate holds a pooled connection and works the server; without a
# ceiling on the rows, `SELECT * FROM states` over a year loads tens of
# millions of them and takes the process down before anything is drawn.


def _json_default(obj):
    """Encode values json cannot serialize natively, for the jsonb codec.

    `_sanitize_obj` already stringifies unknown objects, so little reaches
    here — but a bare ``date`` does, and Home Assistant's JSONEncoder only
    handles ``datetime``. Without this it raises TypeError and takes the whole
    flush batch down with it.
    """
    if isinstance(obj, uuid.UUID):
        return str(obj)
    if isinstance(obj, (dt_datetime, date)):
        return obj.isoformat()
    return JSONEncoder().default(obj)


def _affected_rows(status: str) -> int:
    """Row count from an asyncpg command tag ('UPDATE 12'), or -1 if unparsable."""
    try:
        return int(str(status).rsplit(" ", 1)[-1])
    except (ValueError, IndexError):
        return -1


# An unquoted SQL identifier. Table and schema names reach SQL through
# f-strings, so both are held to it rather than escaped at each call site.
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _validate_table_name(name: str) -> str:
    """Validate that a table name contains only safe characters.

    Table names are used in SQL f-strings and must be restricted to
    alphanumeric characters and underscores to prevent SQL injection.

    Raises ValueError if the name is invalid.
    """
    if not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(
            f"Invalid table name '{name}': only letters, digits, and underscores are allowed"
        )
    return name


def _validate_schema_name(name: str) -> str:
    """Validate a PostgreSQL schema name, empty meaning "leave search_path alone".

    Same rule as a table name: the value is quoted into `SET search_path` and
    `CREATE SCHEMA`, both of which are DDL that cannot take a parameter.

    Raises ValueError if the name is invalid.
    """
    name = (name or "").strip()
    if not name:
        return ""
    if not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(
            f"Invalid schema name '{name}': only letters, digits, and underscores are allowed"
        )
    return name


# A PostgreSQL interval literal, restricted to what a retention policy needs:
# one or more "<number> <unit>" pairs. Retention values are interpolated into
# SQL and every match is dropped chunks, so anything else is refused outright.
_INTERVAL_UNIT = r"(?:second|minute|hour|day|week|month|year)s?"
_INTERVAL_RE = re.compile(
    rf"^\s*\d+\s*{_INTERVAL_UNIT}(?:\s+\d+\s*{_INTERVAL_UNIT})*\s*$",
    re.IGNORECASE,
)


async def ensure_timescaledb(conn) -> bool:
    """Make sure the TimescaleDB extension is usable, enabling it if we can.

    Scribe is a TimescaleDB integration: without the extension, chunking,
    compression, retention and every size sensor do nothing. The most common
    reason it is missing is simply a forgotten `CREATE EXTENSION` — and a
    database user with CREATE on the database (what the documented setup grants)
    can run it themselves, so Scribe does it rather than making the user go
    read the logs to find out why half of it is inert.

    Returns True if the extension is installed once this returns. Never raises:
    a database that says no is a `False`, which the caller turns into either a
    refused setup or a Repairs issue.
    """
    try:
        if await conn.fetchval(
            "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'timescaledb')"
        ):
            return True
    except Exception as e:
        _LOGGER.debug(
            "[writer.ensure_timescaledb] Extension check failed: %s (%s)",
            e,
            type(e).__name__,
        )
        return False

    try:
        available = await conn.fetchval(
            "SELECT EXISTS (SELECT FROM pg_available_extensions "
            "WHERE name = 'timescaledb')"
        )
    except Exception as e:
        _LOGGER.debug(
            "[writer.ensure_timescaledb] Availability check failed: %s (%s)",
            e,
            type(e).__name__,
        )
        return False

    if not available:
        _LOGGER.debug(
            "[writer.ensure_timescaledb] The TimescaleDB extension is not "
            "installed on this PostgreSQL server, so it cannot be enabled."
        )
        return False

    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    except Exception as e:
        _LOGGER.debug(
            "[writer.ensure_timescaledb] Could not enable the extension "
            "(needs CREATE on the database): %s (%s)",
            e,
            type(e).__name__,
        )
        return False

    _LOGGER.info(
        "[writer.ensure_timescaledb] TimescaleDB was available but not enabled "
        "on this database — Scribe enabled it."
    )
    return True


@dataclass(frozen=True)
class _Rollup:
    """One summary of `states_raw`: what it buckets by, and how it is kept."""

    aggregate: str
    view: str
    bucket: str
    #: How far back a refresh looks, so a late batch still lands in it.
    start_offset: str
    schedule: str


# Hourly for the last weeks of a chart, daily for the years behind it.
_ROLLUPS = (
    _Rollup("states_hourly_raw", "states_hourly", "1 hour", "3 days", "30 minutes"),
    _Rollup("states_daily_raw", "states_daily", "1 day", "30 days", "1 hour"),
)


_ENTITY_COLUMNS = (
    "entity_id",
    "unique_id",
    "platform",
    "domain",
    "name",
    "device_id",
    "area_id",
    "capabilities",
)


def _entity_row(entity: dict) -> tuple:
    """The entities-table row for one registry entry, in column order."""
    return tuple(entity.get(column) for column in _ENTITY_COLUMNS)


def _entity_unchanged(row, entity: dict) -> bool:
    """True when the stored row already matches the registry entry.

    entity_id is what the row was looked up by, so only the rest is compared.
    """
    return all(row[column] == entity.get(column) for column in _ENTITY_COLUMNS[1:])


def _partition_entities(entities: list[dict], existing: dict) -> tuple[list, list]:
    """Split registry entries into rows to insert and rows to update.

    Entries whose stored row is already identical are in neither list: writing
    them back would burn a SERIAL id and dirty a page for nothing.
    """
    to_insert: list[tuple] = []
    to_update: list[tuple] = []
    for entity in entities:
        eid = entity.get("entity_id")
        if not eid:
            continue
        row = existing.get(eid)
        if row is None:
            to_insert.append(_entity_row(entity))
        elif not _entity_unchanged(row, entity):
            to_update.append(_entity_row(entity))
    return to_insert, to_update


# Returned by `_sanitize_scalar` for anything that is not a leaf value. A
# sentinel rather than None, which is itself a perfectly good sanitized value.
# Used on the fast path and again on both collision paths.
_RENAME_ENTITY_SQL = "UPDATE entities SET entity_id = $1 WHERE entity_id = $2"

# TimescaleDB (2.11 and later) refuses a single transaction that decompresses
# more than this many rows, 100 000 by default. Folding one entity's history
# into another rewrites every row of it, and an old history lives in compressed
# chunks (#113).
_DECOMPRESSION_LIMIT_GUC = "timescaledb.max_tuples_decompressed_per_dml_transaction"

# Whether a hypertable compresses the way Scribe sets it: segmented by $3 alone,
# ordered by `time` descending alone. $1 is the table, $2 its schema. The view
# spells the order as SQL, and quotes `time` because it is a keyword.
_COLUMNSTORE_SETTINGS_SQL = """
    SELECT coalesce(
        bool_or(
            h.compression_enabled
            AND s.segmentby = $3::text
            AND s.orderby IN ('"time" DESC', 'time DESC')
        ),
        false)
    FROM timescaledb_information.hypertables h
    JOIN timescaledb_information.hypertable_columnstore_settings s
      ON s.hypertable = format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass
    WHERE h.hypertable_name = $1 AND h.hypertable_schema = $2
"""

# The same question before TimescaleDB 2.18.
_COMPRESSION_SETTINGS_SQL = """
    SELECT coalesce(
        bool_or(h.compression_enabled)
        AND array_agg(s.attname::text ORDER BY s.segmentby_column_index)
            FILTER (WHERE s.segmentby_column_index IS NOT NULL)
            = ARRAY[$3::text]
        AND array_agg(s.attname::text ORDER BY s.orderby_column_index)
            FILTER (WHERE s.orderby_column_index IS NOT NULL)
            = ARRAY['time']
        AND bool_and(NOT s.orderby_asc)
            FILTER (WHERE s.orderby_column_index IS NOT NULL),
        false)
    FROM timescaledb_information.hypertables h
    JOIN timescaledb_information.compression_settings s
      ON s.hypertable_schema = h.hypertable_schema
     AND s.hypertable_name = h.hypertable_name
    WHERE h.hypertable_name = $1 AND h.hypertable_schema = $2
"""

# The rename issues that mean "this entity's history is split and the merge is
# still owed". Kept across restarts so the merge is retried at startup.
_PENDING_MERGE_ISSUES = frozenset({"rename_failed", "history_split"})

_NOT_SCALAR = object()


def _sanitize_key(key) -> str:
    """Make a mapping key something jsonb can actually hold.

    Two ways an attribute key kills a write, both fatal to the *whole* batch
    and both permanent — the batch is re-buffered and fails again on every
    retry. A null byte, which PostgreSQL refuses in a key exactly as in a
    value ("\\u0000 cannot be converted to text"), and a key that is not a
    string — a tuple, say — which `json.dumps` refuses outright. Values were
    already cleaned before reaching the codec; keys were not.
    """
    if not isinstance(key, str):
        key = str(key)
    return key.replace("\0", "")


def _validate_interval(value: str) -> str:
    """Validate an interval string before it reaches SQL.

    Raises ValueError if the value is not a plain "<number> <unit>" interval.
    """
    if not _INTERVAL_RE.fullmatch(value or ""):
        raise ValueError(
            f"Invalid interval '{value}': expected something like '30 days', "
            "'6 months' or '1 year'"
        )
    return value.strip()


@dataclass(frozen=True)
class WriterConfig:
    """Everything the writer needs, resolved once by setup.

    Passed as one object rather than as twenty-three parameters: the call sites
    were long enough that a misplaced argument was easy to write and hard to
    see, and every default lives here instead of being repeated at each of them.
    """

    db_url: str
    db_schema: str = DEFAULT_DB_SCHEMA
    chunk_interval: str = DEFAULT_CHUNK_TIME_INTERVAL
    compress_after: str = DEFAULT_COMPRESS_AFTER
    retention_states: str = DEFAULT_RETENTION_STATES
    retention_events: str = DEFAULT_RETENTION_EVENTS
    record_states: bool = DEFAULT_RECORD_STATES
    record_events: bool = DEFAULT_RECORD_EVENTS
    record_state_context: bool = DEFAULT_RECORD_STATE_CONTEXT
    batch_size: int = DEFAULT_BATCH_SIZE
    flush_interval: int = DEFAULT_FLUSH_INTERVAL
    max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE
    buffer_on_failure: bool = DEFAULT_BUFFER_ON_FAILURE
    table_name_states: str = DEFAULT_TABLE_NAME_STATES
    table_name_events: str = DEFAULT_TABLE_NAME_EVENTS
    use_ssl: bool = DEFAULT_DB_SSL
    ssl_root_cert: str | None = None
    ssl_cert_file: str | None = None
    ssl_key_file: str | None = None
    enable_table_areas: bool = DEFAULT_ENABLE_AREAS
    enable_table_devices: bool = DEFAULT_ENABLE_DEVICES
    enable_table_integrations: bool = DEFAULT_ENABLE_INTEGRATIONS
    enable_table_users: bool = DEFAULT_ENABLE_USERS
    enable_stats_io: bool = DEFAULT_ENABLE_STATS_IO
    enable_rollups: bool = DEFAULT_ENABLE_ROLLUPS
    query_timeout: int = DEFAULT_QUERY_TIMEOUT
    query_max_rows: int = DEFAULT_QUERY_MAX_ROWS


class ScribeWriter:
    """Handle database connections and writing.

    This class runs as an asyncio task. It maintains a queue of events to be written.
    Data is flushed to the database when the queue reaches BATCH_SIZE or when
    FLUSH_INTERVAL seconds have passed.

    Uses asyncpg directly (no SQLAlchemy) to avoid the greenlet dependency.
    """

    def __init__(self, hass: HomeAssistant, config: WriterConfig):
        """Initialize the writer."""
        self.hass = hass
        self.config = config

        # Normalize DSN - strip SQLAlchemy dialect prefix if present
        self.db_url = _normalize_dsn(config.db_url)

        # Empty = use whatever the connection already resolves to. Non-empty =
        # Scribe creates the schema and puts it first on the session's
        # search_path, so every unqualified name below lands in it.
        self.db_schema = _validate_schema_name(config.db_schema)
        # What the catalog lookups filter on: the configured schema once it is
        # in place, otherwise whatever `current_schema()` reports. Resolved by
        # `_ensure_schema`; `public` until then, and on a database that never
        # answered.
        self.active_schema = self.db_schema or "public"

        self.chunk_interval = config.chunk_interval
        self.compress_after = config.compress_after
        # Empty = no retention policy. Non-empty = Scribe keeps the policy on
        # its own tables in sync with this value, dropping chunks older than it.
        self.retention_states = (config.retention_states or "").strip()
        self.retention_events = (config.retention_events or "").strip()
        self.record_states = config.record_states
        self.record_events = config.record_events
        self.record_state_context = config.record_state_context
        self.batch_size = config.batch_size
        self.flush_interval = config.flush_interval
        self.max_queue_size = config.max_queue_size
        self.buffer_on_failure = config.buffer_on_failure
        self.table_name_states = _validate_table_name(config.table_name_states)
        self.table_name_events = _validate_table_name(config.table_name_events)
        self.use_ssl = config.use_ssl
        self.ssl_root_cert = config.ssl_root_cert
        self.ssl_cert_file = config.ssl_cert_file
        self.ssl_key_file = config.ssl_key_file
        self.enable_table_areas = config.enable_table_areas
        self.enable_table_devices = config.enable_table_devices
        self.enable_table_integrations = config.enable_table_integrations
        self.enable_table_users = config.enable_table_users
        self.enable_stats_io = config.enable_stats_io
        self.enable_rollups = config.enable_rollups
        # Not a setting: an attribute so tests can shorten it.
        self.startup_lock_timeout = STARTUP_LOCK_TIMEOUT
        self.query_timeout = config.query_timeout
        self.query_max_rows = config.query_max_rows

        # Stats for sensors
        self._states_written = 0
        self._events_written = 0
        self._last_write_duration = None
        self._connected = False
        self._last_error = None
        self._states_history = deque()
        self._events_history = deque()
        self._dropped_events = 0

        # Queue
        self._queue: deque = deque(maxlen=config.max_queue_size)
        self._flush_pending = False  # Prevent multiple flush tasks
        # Serializes every write that touches entity metadata (rename_entity,
        # write_entities, and the flush section that resolves/uses metadata_ids).
        # HA fires registry events as concurrent tasks: without this, a metadata
        # sync can insert the destination row mid-rename (self-collision), or a
        # flush can COPY states to a metadata_id a rename just merged away.
        self._metadata_lock = asyncio.Lock()
        # Consecutive failed flushes, used to decide when a transient blip has
        # become a condition worth surfacing in Repairs.
        self._consecutive_flush_failures = 0
        # Reconnection backoff, used while the database is unreachable.
        self._connect_delay = RECONNECT_MIN_DELAY
        self._next_connect_attempt = 0.0
        # Strong references to fire-and-forget flush tasks (see `enqueue`).
        self._background_tasks: set[asyncio.Task] = set()
        # Resolved once per start, before the hypertable steps run.
        self._has_timescaledb = False
        # What the server runs, for diagnostics and system health. None until
        # a connection has read them.
        self._postgresql_version: str | None = None
        self._timescaledb_version: str | None = None
        # Whether states_raw carries its (metadata_id, time) primary key, which
        # is what drops a row already recorded. Databases created before 3.6 do
        # not have it and no release ever added it, so the startup snapshot is
        # skipped there rather than duplicating the history at every restart.
        self._states_deduplicated = False
        # Whether states are written with their context: the option is on and
        # states_raw has the columns. Settled at each start by
        # `_init_state_context_columns`.
        self._state_context_columns = False
        # Set when the database predates Scribe 3.0: nothing is recorded until
        # it is converted, so there is no point queuing anything either.
        self._legacy_blocked = False
        # Set when a configured `db_schema` could not be reached. Recording is
        # refused rather than silently redirected: a search_path entry that
        # does not exist is not an error in PostgreSQL, it just falls through
        # to the next one — so carrying on would write the history into
        # `public` while the user believes it is going somewhere else.
        self._schema_blocked = False

        # asyncpg connection pool (replaces SQLAlchemy engine)
        self._pool: asyncpg.Pool = None
        self._engine = None

        self._task = None
        self._running = False

        # ID Cache: entity_id -> metadata_id
        self._entity_id_map: dict[str, int] = {}
        # Reverse Cache: metadata_id -> entity_id (for debugging/renames if needed)
        self._metadata_id_map: dict[int, str] = {}

    # ------------------------------------------------------------------
    # Internal helpers: acquire connection with/without transaction
    # ------------------------------------------------------------------

    def _qualified(self, relation: str) -> str:
        """`schema.relation`, for the statements that must not follow search_path.

        Creating and reading unqualified is exactly what `search_path` is for.
        *Dropping* is not: DROP resolves across the whole path, so an install
        recording into its own schema would find — and remove — the `states`
        view or the legacy index of another install sitting in `public`.
        """
        return f'"{self.active_schema}"."{relation}"'

    async def _execute(self, sql: str, *args):
        """Execute a statement (no return value needed) using a pooled connection."""
        async with self._pool.acquire() as conn:
            await conn.execute(sql, *args)

    async def _execute_many(self, sql: str, args_list: list):
        """Execute a statement for each row in args_list inside a transaction."""
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(sql, args_list)

    async def _copy_records(
        self,
        conn: asyncpg.Connection,
        table_name: str,
        columns: list[str],
        records: list[tuple[Any, ...]],
        conflict_target: str | None = None,
    ):
        """Write batched records via PostgreSQL COPY, falling back to executemany if unavailable.

        COPY has no ON CONFLICT clause, so a row colliding with one already in
        the table aborts the batch. When `conflict_target` is given, such a
        collision is retried row-by-row with ON CONFLICT DO NOTHING: slower,
        but only on the failure path, and it keeps a re-buffered batch that
        overlaps already-written history from failing forever.
        """
        if not records:
            return

        if hasattr(conn, "copy_records_to_table"):
            try:
                # SAVEPOINT: Postgres marks a transaction failed after any
                # error, so the fallback below needs the error contained.
                async with conn.transaction():
                    await conn.copy_records_to_table(
                        table_name=table_name,
                        records=records,
                        columns=columns,
                    )
                return
            except asyncpg.UniqueViolationError:
                if conflict_target is None:
                    raise
                _LOGGER.warning(
                    "[writer._copy_records] COPY into %s hit an existing row; "
                    "retrying %d records with ON CONFLICT (%s) DO NOTHING.",
                    table_name,
                    len(records),
                    conflict_target,
                )

        placeholders = ", ".join(f"${idx}" for idx in range(1, len(columns) + 1))
        fallback_sql = (
            f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"
        )
        if conflict_target:
            fallback_sql += f" ON CONFLICT ({conflict_target}) DO NOTHING"
        await conn.executemany(fallback_sql, records)

    async def _fetchval(self, sql: str, *args):
        """Fetch a single scalar value."""
        async with self._pool.acquire() as conn:
            return await conn.fetchval(sql, *args)

    async def _fetchrow(self, sql: str, *args):
        """Fetch a single row."""
        async with self._pool.acquire() as conn:
            return await conn.fetchrow(sql, *args)

    async def _fetch(self, sql: str, *args):
        """Fetch all rows."""
        async with self._pool.acquire() as conn:
            return await conn.fetch(sql, *args)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def _build_ssl_context(self):
        """Return the ssl argument for `create_pool`: a context, or False.

        Certificate paths may be given relative to the Home Assistant config
        directory, and building the context reads files from disk — so it runs
        in an executor rather than on the event loop.
        """
        if not self.use_ssl:
            # Turning TLS off reloads the entry without restarting Home
            # Assistant: an issue about certificates no longer in use would
            # otherwise stay up until the next restart.
            self._clear_issue(ISSUE_SSL_DEGRADED)
            return False

        def resolve_path(path_str):
            if not path_str:
                return None
            path = Path(path_str)
            if not path.is_absolute():
                return str(Path(self.hass.config.config_dir) / path)
            return str(path)

        _LOGGER.debug("[writer.start] SSL enabled, creating SSL context in executor...")
        context, problems = await self.hass.async_add_executor_job(
            _create_ssl_context,
            resolve_path(self.ssl_root_cert),
            resolve_path(self.ssl_cert_file),
            resolve_path(self.ssl_key_file),
        )

        if problems:
            # The connection will still be encrypted; what the user configured
            # on top of that is not in force. Saying so is the whole point —
            # a client certificate that never loads looks exactly like one that
            # works, right up until an audit.
            self._report_issue(
                ISSUE_SSL_DEGRADED,
                "ssl_degraded",
                {"problems": "; ".join(problems)},
                severity=ir.IssueSeverity.WARNING,
            )
        else:
            self._clear_issue(ISSUE_SSL_DEGRADED)

        return context

    def _server_settings(self) -> dict[str, str] | None:
        """Session settings sent in the connection's startup packet.

        `search_path` has to go here rather than in the pool's `init` hook:
        asyncpg resets a connection when it is released back to the pool, and
        `RESET ALL` takes any `SET` issued from `init` with it — the first
        acquire would use the configured schema and every later one would
        quietly fall back to `public`. A startup parameter is what `RESET ALL`
        resets *to*, so it survives.

        `public` stays second on the path because that is where the TimescaleDB
        extension installs its functions — `create_hypertable`,
        `add_retention_policy`, `hypertable_detailed_size` — and they have to
        stay callable from here.
        """
        if not self.db_schema:
            return None
        return {"search_path": f'"{self.db_schema}", public'}

    async def _setup_connection(self, conn):
        """Bound lock waits on a connection taken to build the schema.

        Runs at every acquire. A plain `SET` is enough: asyncpg sends
        `RESET ALL` when the connection goes back to the pool, so the bound
        ends with the statement that needed it.
        """
        if _BOUNDED_LOCK_WAIT.get():
            await conn.execute(
                "SELECT set_config('lock_timeout', $1, false)",
                self.startup_lock_timeout,
            )

    async def _connect(self) -> bool:
        """Create the connection pool and build the schema. False if unreachable.

        Used both by `start()` and by the writer loop: a database that is not
        up yet when Home Assistant boots — the two often start together — must
        not leave Scribe dead until the next restart.
        """
        try:
            _LOGGER.debug(
                "[writer.start] Creating asyncpg pool for %s",
                _safe_target(self.db_url),
            )

            ssl_arg = await self._build_ssl_context()

            async def _init_connection(conn):
                # Home Assistant attributes are dicts; encoding them through
                # asyncpg's own jsonb codec avoids a round trip through Python
                # string serialization on every row.
                await conn.set_type_codec(
                    "jsonb",
                    encoder=lambda x: (
                        b"\x01"
                        + json.dumps(x, cls=JSONEncoder, default=_json_default).encode(
                            "utf-8"
                        )
                    ),
                    decoder=lambda x: json.loads(x[1:].decode("utf-8")),
                    schema="pg_catalog",
                    format="binary",
                )

            self._pool = await asyncpg.create_pool(
                dsn=self.db_url,
                min_size=1,
                max_size=10,
                ssl=ssl_arg,
                init=_init_connection,
                setup=self._setup_connection,
                server_settings=self._server_settings(),
            )
            self._engine = self._pool

            _LOGGER.debug(
                "[writer.start] asyncpg pool created successfully (host=%s, ssl=%s)",
                _safe_target(self.db_url),
                bool(ssl_arg),
            )
            self._clear_issue(ISSUE_DB_UNREACHABLE)
        except Exception as e:
            _LOGGER.error(
                "[writer.start] Failed to create asyncpg pool for %s: %s (%s). Check DB URL, credentials, network and SSL configuration.",
                _safe_target(self.db_url),
                e,
                type(e).__name__,
                exc_info=True,
            )
            # Nothing is being recorded until this is fixed, and the only other
            # signal is a log line at startup.
            self._report_issue(
                ISSUE_DB_UNREACHABLE,
                "db_unreachable",
                {
                    "host": _safe_target(self.db_url),
                    "error": f"{e} ({type(e).__name__})",
                },
                severity=ir.IssueSeverity.ERROR,
            )
            self._pool = None
            self._engine = None
            return False

        await self.init_db()
        return self._connected

    async def _ensure_connected(self) -> bool:
        """Reconnect if needed, no more often than the backoff allows.

        The backoff doubles up to RECONNECT_MAX_DELAY so a database that is
        down for an hour is not hammered every flush interval, while one that
        is merely slow to boot is picked up within seconds.
        """
        if self._pool is not None:
            return True

        now = time.time()
        if now < self._next_connect_attempt:
            return False

        self._next_connect_attempt = now + self._connect_delay
        if await self._connect():
            _LOGGER.info(
                "[writer._ensure_connected] Reconnected to %s — %d buffered item(s) will be written",
                _safe_target(self.db_url),
                len(self._queue),
            )
            self._connect_delay = RECONNECT_MIN_DELAY
            return True

        self._connect_delay = min(self._connect_delay * 2, RECONNECT_MAX_DELAY)
        _LOGGER.debug(
            "[writer._ensure_connected] Still unreachable; next attempt in %ss (%d item(s) buffered)",
            self._connect_delay,
            len(self._queue),
        )
        return False

    async def start(self):
        """Start the writer task.

        A database that cannot be reached does not stop the writer: the loop
        keeps buffering and retries the connection, so history recorded while
        the database was down is written once it returns.
        """
        try:
            if self._running:
                return

            _LOGGER.debug("[writer.start] Starting ScribeWriter...")
            self._running = True

            if self._pool is None:
                await self._connect()
            else:
                # A pool handed in (a restart, or a test): the schema still has
                # to be checked, which _connect would otherwise have done.
                await self.init_db()

            self._task = asyncio.create_task(self._run())
            if self._pool is None:
                _LOGGER.warning(
                    "[writer.start] Database unreachable at startup — buffering and retrying in the background."
                )
            else:
                _LOGGER.info("[writer.start] ScribeWriter started successfully")

        except Exception as e:
            _LOGGER.error(
                "[writer.start] Unexpected error starting ScribeWriter: %s (%s)",
                e,
                type(e).__name__,
                exc_info=True,
            )
            raise

    async def _row_count(self, relation: str) -> int:
        """Exact row count for a relation.

        There is no cheap shortcut here. TimescaleDB's approximate_row_count()
        looks tempting — 21 ms against a full scan — but it derives compressed
        chunks from `reltuples`, which counts *batches* and assumes each is
        full. Measured on a real chunk: 1 270 000 estimated against 444 968
        actual, 2.85x too high. A "total written" counter that overstates by
        nearly three times is worse than a slow one, so the exact count stands
        and the cost is avoided by not asking unless someone is looking (see
        _get_initial_counts).
        """
        return await self._fetchval(f"SELECT count(*) FROM {relation}") or 0

    async def _get_initial_counts(self):
        """Seed the written-rows counters from the database, if anyone reads them.

        These two numbers exist only to feed the I/O statistics sensors, which
        are opt-in and off by default. Counting them means aggregating every
        row across every chunk — 90 million rows over 103 compressed chunks on
        a real installation — so an install that does not display them should
        not pay for them at every Home Assistant start.
        """
        if not self.enable_stats_io:
            _LOGGER.debug(
                "[writer._get_initial_counts] I/O statistics are disabled; "
                "skipping the initial row counts."
            )
            return

        _LOGGER.debug("[writer._get_initial_counts] Fetching initial row counts...")
        try:
            if self.record_states:
                # states_raw, not the `states` view: the view drives a lateral
                # join through the entities table to reach the same rows, which
                # measured 173 ms against 40 ms for 400 000 rows. Same number,
                # four times the work — the mistake the compression statistics
                # made until 3.8.
                self._states_written = await self._row_count("states_raw")

            if self.record_events:
                self._events_written = await self._row_count(self.table_name_events)

            _LOGGER.debug(
                "[writer._get_initial_counts] Initial counts: states=%d, events=%d",
                self._states_written,
                self._events_written,
            )
        except Exception as e:
            _LOGGER.warning(
                "[writer._get_initial_counts] Failed to fetch initial counts from tables (states=%s, events=%s): %s (%s)",
                self.table_name_states,
                self.table_name_events,
                e,
                type(e).__name__,
            )

    async def _ensure_metadata_ids(self, entity_ids: list[str]):
        """Ensure all entity_ids have a metadata_id in the cache."""
        missing = [eid for eid in entity_ids if eid not in self._entity_id_map]
        if not missing:
            return

        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    # Insert missing entities
                    await conn.executemany(
                        "INSERT INTO entities (entity_id) VALUES ($1) ON CONFLICT (entity_id) DO NOTHING",
                        [(eid,) for eid in missing],
                    )

                    # Fetch IDs for the missing ones
                    rows = await conn.fetch(
                        "SELECT entity_id, id FROM entities WHERE entity_id = ANY($1)",
                        missing,
                    )

                    count = 0
                    for row in rows:
                        self._entity_id_map[row["entity_id"]] = row["id"]
                        self._metadata_id_map[row["id"]] = row["entity_id"]
                        count += 1

                    if count > 0:
                        _LOGGER.debug(
                            "[writer._ensure_metadata_ids] Registered %d new entities (missing=%d)",
                            count,
                            len(missing),
                        )

        except Exception as e:
            _LOGGER.error(
                "[writer._ensure_metadata_ids] Error registering %d new entities (sample=%s): %s (%s)",
                len(missing),
                missing[:5],
                e,
                type(e).__name__,
                exc_info=True,
            )
            # Raised, not swallowed: resolving an entity is part of writing its
            # state, not a best-effort extra. Returning here left every state
            # of an unregistered entity skipped as "unknown entity_id" while
            # the flush reported success — the batch was cleared and those
            # states were gone. The caller re-buffers instead, and the next
            # attempt registers them.
            raise

    async def stop(self):
        """Stop the writer task."""
        _LOGGER.debug("[writer.stop] Stopping ScribeWriter...")
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                # Not re-raised on purpose: this is the cancellation *we* just
                # requested two lines up, not one aimed at `stop()`. Letting it
                # out would abort Home Assistant's unload for no reason.
                _LOGGER.debug("[writer.stop] Writer task cancelled as expected")
            except Exception as e:
                _LOGGER.error(
                    "[writer.stop] Error waiting for writer task to stop: %s (%s)",
                    e,
                    type(e).__name__,
                    exc_info=True,
                )

        # Final flush
        try:
            await self._flush()
        except Exception as e:
            _LOGGER.error(
                "[writer.stop] Error during final flush (queue_size=%d): %s (%s)",
                len(self._queue),
                e,
                type(e).__name__,
                exc_info=True,
            )

        if self._pool:
            try:
                await self._pool.close()
                self._pool = None
                self._engine = None
                _LOGGER.debug("[writer.stop] Pool closed")
            except Exception as e:
                _LOGGER.error(
                    "[writer.stop] Error closing asyncpg pool: %s (%s)",
                    e,
                    type(e).__name__,
                    exc_info=True,
                )

    async def _run(self):
        """Main loop."""
        _LOGGER.debug("[writer._run] ScribeWriter loop started")

        # Fetch initial counts (background - might take a while on large DBs)
        try:
            await self._get_initial_counts()
        except Exception as e:
            _LOGGER.warning(
                "[writer._run] Failed to fetch initial (background) counts: %s (%s)",
                e,
                type(e).__name__,
            )

        while self._running:
            try:
                await asyncio.sleep(self.flush_interval)
                # Nothing can be written without a pool, and flushing would
                # just re-buffer the batch; reconnect first, on a backoff.
                if not await self._ensure_connected():
                    self._warn_if_buffer_full()
                    continue
                await self._flush()
            # No `except asyncio.CancelledError` here on purpose: it derives
            # from BaseException, so the handler below never sees it and the
            # cancellation `stop()` requests propagates — a loop that caught it
            # and broke out would end up reporting itself as completed.
            except Exception as e:
                _LOGGER.error(
                    "[writer._run] Error in writer loop (flush_interval=%ss, queue_size=%d): %s (%s)",
                    self.flush_interval,
                    len(self._queue),
                    e,
                    type(e).__name__,
                    exc_info=True,
                )
                # Prevent tight loop if persistent error
                await asyncio.sleep(5)

    def enqueue(self, data: dict[str, Any]):
        """Add data to the queue.

        This is called from the main loop, so it shouldn't block.
        We use deque with maxlen, so old items are automatically dropped if full.
        """
        try:
            if not self._running or self._legacy_blocked or self._schema_blocked:
                return

            self._queue.append(data)

            # Trigger flush if batch size reached (but only if no flush is already pending)
            if len(self._queue) >= self.batch_size and not self._flush_pending:
                self._flush_pending = True
                _LOGGER.debug(
                    "[writer.enqueue] Batch size reached (%d >= %d), triggering flush",
                    len(self._queue),
                    self.batch_size,
                )
                # Keep a strong reference: the event loop only holds weak
                # ones, so a fire-and-forget task can be garbage-collected
                # while it runs — here that would drop a batch already
                # drained out of the queue, with nothing raised anywhere.
                task = asyncio.create_task(self._flush())
                self._background_tasks.add(task)
                task.add_done_callback(self._background_tasks.discard)
        except Exception as e:
            _LOGGER.error(
                "[writer.enqueue] Error enqueuing data (type=%s, keys=%s): %s (%s)",
                data.get("type") if isinstance(data, dict) else type(data).__name__,
                list(data.keys()) if isinstance(data, dict) else None,
                e,
                type(e).__name__,
                exc_info=True,
            )

    # ------------------------------------------------------------------
    # Database initialisation
    # ------------------------------------------------------------------

    async def _ensure_schema(self, conn) -> bool:
        """Put the configured schema in place, and prove writes will land in it.

        PostgreSQL does not fail on a `search_path` entry that does not exist —
        it just moves on to the next one. So a schema Scribe could not create
        (no CREATE on the database, most often) would not raise anywhere:
        `search_path` would quietly resolve to `public` and the whole history
        would be recorded there, under a UI still showing the schema the user
        asked for. The only reliable check is to ask the session where it
        actually ended up, which is what `current_schema()` answers.

        Returns False when the configured schema is not the one in effect, and
        recording is refused. With nothing configured this only resolves the
        name the catalog lookups filter on, and always returns True.
        """
        if not self.db_schema:
            # A DSN carrying its own `options=-csearch_path=...`, or a role
            # with a `search_path` default, lands here: the catalog filters
            # below must follow the connection rather than assume `public`.
            current = await conn.fetchval("SELECT current_schema()")
            self.active_schema = current or "public"
            return True

        try:
            await conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{self.db_schema}"')
        except Exception as e:
            # Not fatal on its own: a schema someone else created and granted
            # USAGE on is perfectly usable without CREATE on the database.
            # `current_schema()` below is what decides.
            _LOGGER.debug(
                "[writer._ensure_schema] Could not create schema '%s': %s (%s)",
                self.db_schema,
                e,
                type(e).__name__,
            )

        current = await conn.fetchval("SELECT current_schema()")
        if current != self.db_schema:
            self._schema_blocked = True
            self._connected = False
            _LOGGER.error(
                "[writer._ensure_schema] Schema '%s' is not usable (writes would "
                "go to '%s' instead): recording nothing rather than filling the "
                "wrong schema. Create it and grant USAGE and CREATE on it to the "
                "Scribe database user, then restart Home Assistant.",
                self.db_schema,
                current,
            )
            self._report_issue(
                ISSUE_SCHEMA_UNAVAILABLE,
                "schema_unavailable",
                {
                    "schema": self.db_schema,
                    "fallback": current or "none",
                    "host": _safe_target(self.db_url),
                },
                severity=ir.IssueSeverity.ERROR,
            )
            return False

        self._schema_blocked = False
        self.active_schema = self.db_schema
        self._clear_issue(ISSUE_SCHEMA_UNAVAILABLE)
        return True

    async def _create_tables(self, conn):
        """Create every table this configuration asks for, in dependency order."""
        # entities FIRST: the states view depends on it, and runtime state
        # writes always upsert into it.
        await self._init_entities_table(conn)

        for enabled, create in (
            (self.enable_table_users, self._init_users_table),
            (self.enable_table_areas, self._init_areas_table),
            (self.enable_table_devices, self._init_devices_table),
            (self.enable_table_integrations, self._init_integrations_table),
            # states and events come after entities exists
            (self.record_states, self._init_states_table),
            (self.record_events, self._init_events_table),
        ):
            if enabled:
                await create(conn)

        if not self.record_states:
            # The view is only (re)built while states are recorded. Nothing
            # re-checks it otherwise, so an issue about it would stay up until
            # the next restart — which would then drop it and never raise it
            # again. A reload has to leave the panel as a restart would.
            self._clear_issue(ISSUE_VIEW_FAILED)

    def _retire_table_issues(self, table: str):
        """Clear every issue about a table Scribe no longer manages.

        Turning recording off for states or events reloads the entry, and the
        storage checks then skip that table — so nothing would clear what they
        said about it last time. A restart drops those issues anyway (they are
        not persistent) and never raises them again: a reload must end up in
        the same place.
        """
        for issue in (
            ISSUE_NO_HYPERTABLE,
            ISSUE_NO_COMPRESSION,
            ISSUE_RETENTION_FAILED,
        ):
            self._clear_issue(issue.format(table=table))

    async def _init_hypertables(self):
        """Convert and tune each recorded table, one failure never stopping another.

        Each table gets its own try: a states_raw that cannot be converted must
        not leave events unchunked as well.
        """
        for enabled, table, segment_by, retention in (
            (self.record_states, "states_raw", "metadata_id", self.retention_states),
            (
                self.record_events,
                self.table_name_events,
                "event_type",
                self.retention_events,
            ),
        ):
            if not enabled:
                self._retire_table_issues(table)
                continue
            try:
                await self._init_hypertable(table, segment_by, retention)
            except Exception as e:
                _LOGGER.error(
                    "[writer.init_db] Failed to init hypertable/compression for %s (chunk=%s, compress_after=%s): %s (%s)",
                    table,
                    self.chunk_interval,
                    self.compress_after,
                    e,
                    type(e).__name__,
                    exc_info=True,
                )

    async def init_db(self):
        """Initialize database tables, never waiting long for a lock.

        See STARTUP_LOCK_TIMEOUT: each connection taken from here on, until
        this returns, gives up on a lock after that long.
        """
        token = _BOUNDED_LOCK_WAIT.set(True)
        try:
            await self._init_db()
        finally:
            _BOUNDED_LOCK_WAIT.reset(token)

    async def _init_db(self):
        """Initialize database tables."""
        _LOGGER.debug("[writer.init_db] Initializing database...")
        if not self._pool:
            _LOGGER.warning(
                "[writer.init_db] No connection pool available, skipping DB initialization"
            )
            return

        try:
            # 1. Settle which schema everything below reads and writes. It
            # comes before the legacy check on purpose: that check looks for
            # relations by name, and in the wrong schema it would find another
            # installation's `states` and block on it.
            async with self._pool.acquire() as conn:
                if not await self._ensure_schema(conn):
                    return

            # 2. Refuse to touch a pre-3.0 database (see _detect_legacy_schema)
            async with self._pool.acquire() as conn:
                legacy = await self._detect_legacy_schema(conn)
            if legacy:
                self._block_on_legacy_schema(legacy)
                return

            # 3. Create tables (own transaction)
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await self._create_tables(conn)

            self._states_deduplicated = await self._states_have_primary_key()

            # Whether the storage features exist at all decides both what to
            # attempt below and whether a failure means anything to the user.
            self._has_timescaledb = await self._check_timescaledb_available()

            await self._init_hypertables()

            # After the hypertables: a continuous aggregate needs one.
            await self._init_rollups()

            _LOGGER.info("[writer.init_db] Database initialized successfully")
            self._connected = True
            self._clear_issue(ISSUE_DB_UNREACHABLE)
            self._clear_issue(ISSUE_SCHEMA_FAILED)
            # The database was converted (or replaced) since the last start.
            self._clear_issue(ISSUE_LEGACY_SCHEMA)
            self._clear_issue(ISSUE_SCHEMA_UNAVAILABLE)

        except Exception as e:
            _LOGGER.error(
                "[writer.init_db] Error initializing database: %s (%s)",
                e,
                type(e).__name__,
                exc_info=True,
            )
            self._connected = False
            # The database answers but Scribe could not build its schema —
            # typically missing privileges. Nothing is recorded, and the only
            # other sign is one line in a log nobody reads on a good day.
            self._report_issue(
                ISSUE_SCHEMA_FAILED,
                "schema_failed",
                {
                    "host": _safe_target(self.db_url),
                    "error": f"{e} ({type(e).__name__})",
                },
                severity=ir.IssueSeverity.ERROR,
            )

    async def _states_have_primary_key(self) -> bool:
        """Whether `states_raw` can drop a row it already holds.

        The key on `(metadata_id, time)` is what makes writing a state twice
        harmless: `COPY` fails on it and the retry passes `ON CONFLICT DO
        NOTHING`. It is part of `CREATE TABLE` since 3.6 and no release ever
        added it to an older table, so a database created by 3.1 to 3.5 still
        has none — and there, writing the same state twice stores it twice.
        """
        if not self.record_states:
            return False
        try:
            return bool(
                await self._fetchval(
                    "SELECT EXISTS (SELECT FROM pg_constraint "
                    "WHERE conrelid = to_regclass($1) AND contype = 'p')",
                    self._qualified("states_raw"),
                )
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer._states_have_primary_key] Could not check the key on "
                "states_raw: %s (%s)",
                e,
                type(e).__name__,
            )
            return False

    @property
    def deduplicates_states(self) -> bool:
        """True when writing a state already recorded is a no-op."""
        return self._states_deduplicated

    async def _detect_legacy_schema(self, conn) -> str | None:
        """Name the pre-3.0 artifact found in the database, or None.

        Scribe 3.0 replaced the `states` table with `states_raw` plus a view,
        and gave `entities` a SERIAL primary key. Converting a database from
        the old layout is what 3.x shipped and 3.9 dropped: the code carried
        an unbounded backfill, a 60-second startup delay and a compression
        dance for a path essentially nobody is still on. Rather than half-run
        it, Scribe now stops and points at the version that can finish the job.

        Detection has to be conservative in both directions — recording is
        refused on a hit, and a miss on a legacy `entities` table would let
        writes fail row by row instead.
        """
        # On 3.x `states` is a view over states_raw. A base table by that name
        # is the pre-3.0 history itself.
        if await conn.fetchval(
            "SELECT EXISTS (SELECT FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_name = 'states' "
            "AND table_type = 'BASE TABLE')",
            self.active_schema,
        ):
            return "states"

        # An older Scribe renamed `states` and was interrupted before (or
        # during) the backfill: the history is there, but nothing reads it.
        if await conn.fetchval(
            "SELECT EXISTS (SELECT FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_name = 'states_legacy')",
            self.active_schema,
        ):
            return "states_legacy"

        # `entities` keyed by entity_id text instead of a SERIAL id. Writes
        # resolve metadata_ids through that column, so this one is fatal.
        if await conn.fetchval(
            "SELECT EXISTS (SELECT FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_name = 'entities')",
            self.active_schema,
        ) and not await conn.fetchval(
            "SELECT EXISTS (SELECT FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = 'entities' "
            "AND column_name = 'id')",
            self.active_schema,
        ):
            return "entities"

        return None

    def _block_on_legacy_schema(self, relation: str):
        """Stop recording and explain how to convert the database.

        Nothing is created, renamed or dropped: the old data stays exactly
        where it is, so installing 3.8 still converts it cleanly. Recording is
        refused rather than half-done — writing into a schema Scribe cannot
        fully build would strand new states in tables the rest of the code
        cannot read.
        """
        self._legacy_blocked = True
        self._connected = False
        _LOGGER.error(
            "[writer._block_on_legacy_schema] Pre-3.0 database detected (`%s`): "
            "this version of Scribe cannot convert it and is recording nothing. "
            "Install Scribe %s, let it run until the migration finishes, then "
            "update again. Your data is untouched.",
            relation,
            LEGACY_MIGRATION_VERSION,
        )
        self._report_issue(
            ISSUE_LEGACY_SCHEMA,
            "legacy_schema",
            {"relation": relation, "version": LEGACY_MIGRATION_VERSION},
            severity=ir.IssueSeverity.ERROR,
        )

    async def _init_states_table(self, conn):
        """Initialize states_raw table and View."""

        # 1. Create states_raw
        _LOGGER.debug("Creating table states_raw if not exists")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS states_raw (
                time TIMESTAMPTZ NOT NULL,
                metadata_id INTEGER NOT NULL,
                state TEXT,
                value DOUBLE PRECISION,
                attributes JSONB,
                PRIMARY KEY (metadata_id, time)
            );
        """)
        # The primary key is already an index on (metadata_id, time), and a
        # B-tree is scanned in either direction — so an extra index on
        # (metadata_id, time DESC) serves no query the key does not, while
        # doubling the index footprint of the largest table and costing every
        # write. Dropped where earlier versions created it.
        # Qualified on both sides: unqualified, this would find and drop the
        # index of an installation recording into another schema.
        legacy_index = self._qualified("states_raw_meta_time_idx")
        if await conn.fetchval(f"SELECT to_regclass('{legacy_index}') IS NOT NULL"):
            _LOGGER.info(
                "[writer._init_states_table] Dropping states_raw_meta_time_idx: "
                "the primary key on (metadata_id, time) already serves those "
                "queries, and maintaining both slows every write."
            )
            try:
                async with conn.transaction():
                    await conn.execute(f"DROP INDEX IF EXISTS {legacy_index}")
            except Exception as e:
                # The index costs writes, not correctness: one that is in use
                # stays until a start finds states_raw free.
                if not _is_lock_timeout(e):
                    raise
                _LOGGER.info(
                    "[writer._init_states_table] states_raw is in use; "
                    "states_raw_meta_time_idx is dropped at a later start."
                )

        # Before the view. Its inner `SELECT * FROM states_raw` is expanded
        # when the view is created, so new columns make it differ from its
        # definition once (its own columns stay the same): the start that adds
        # them is the one that replaces it, rather than the next one.
        self._state_context_columns = await self._init_state_context_columns(conn)

        # 2. The view is created separately: `_init_states_view` refuses to
        # replace a *table* that happens to carry the configured name.
        await self._init_states_view(conn)

        # 3. And the per-entity function next to it, for the queries the view
        # cannot answer quickly.
        await self._init_states_function(conn)

    async def _init_state_context_columns(self, conn) -> bool:
        """Give states_raw the context columns, when `record_state_context` is on.

        Returns whether states are written with their context from now on.

        Named and typed exactly as in `events`, so `states_raw.context_id`
        joins `events.context_id` — the service call, the automation, the
        user behind a state change.

        Turning the option off stops writing them and drops nothing: they are
        recorded history, like a table whose recording is turned off — not
        derived data like the summaries, which Scribe drops and rebuilds.

        Looked up first: ALTER TABLE takes an exclusive lock on states_raw and
        its chunks before `IF NOT EXISTS` is checked, so only a start that has
        something to add runs it (#122). A nullable column without a default
        is a catalog change — no rewrite, compressed chunks included — so the
        lock is held for an instant once it is granted. Waiting for it is
        bounded like any statement of the schema build: a start that gives up
        records states without their context, and the next one adds them.
        """
        if not self.record_state_context:
            return False

        present = await conn.fetchval(
            "SELECT count(*) FROM pg_attribute "
            "WHERE attrelid = to_regclass($1) AND attname = ANY($2::text[]) "
            "AND NOT attisdropped",
            self._qualified("states_raw"),
            list(STATE_CONTEXT_COLUMNS),
        )
        if present < len(STATE_CONTEXT_COLUMNS):
            _LOGGER.info(
                "[writer._init_state_context_columns] Adding the context "
                "columns to states_raw"
            )
            try:
                # A savepoint: this runs inside `_create_tables`' transaction,
                # and a refused ALTER must not take the rest down with it.
                async with conn.transaction():
                    await conn.execute(
                        "ALTER TABLE states_raw "
                        + ", ".join(
                            f"ADD COLUMN IF NOT EXISTS {column} TEXT"
                            for column in STATE_CONTEXT_COLUMNS
                        )
                    )
            except Exception as e:
                if _is_lock_timeout(e):
                    _LOGGER.warning(
                        "[writer._init_state_context_columns] states_raw is in "
                        "use by another session: states are recorded without "
                        "their context until a start can add the columns."
                    )
                else:
                    # States are what Scribe is for; their context is an extra.
                    # Recording carries on without it.
                    _LOGGER.error(
                        "[writer._init_state_context_columns] Could not add the "
                        "context columns to states_raw: %s (%s). States are "
                        "recorded without their context.",
                        e,
                        type(e).__name__,
                    )
                return False

        return True

    async def _init_states_view(self, conn):
        """Create the backward-compatible states view, if the name isn't taken by a table."""
        try:
            is_table = await conn.fetchval(
                "SELECT EXISTS (SELECT FROM information_schema.tables "
                "WHERE table_schema = $2 AND table_name = $1 "
                "AND table_type = 'BASE TABLE')",
                self.table_name_states,
                self.active_schema,
            )
            if is_table:
                _LOGGER.debug(
                    "[writer._init_states_view] '%s' is a table, not a view — leaving it alone rather than dropping it.",
                    self.table_name_states,
                )
                return

            _LOGGER.debug(
                "[writer._init_states_view] Creating/Replacing view '%s'",
                self.table_name_states,
            )
            view = self._qualified(self.table_name_states)
            body = """
                WITH drive AS MATERIALIZED (
                    -- Only the two columns the view projects. `SELECT *`
                    -- materialized every entity's `capabilities` jsonb as well
                    -- — often the largest column in the table — on every query
                    -- through this view, for nothing.
                    SELECT id, entity_id FROM entities
                )
                SELECT
                    s.time,
                    e.entity_id,
                    s.state,
                    s.value,
                    s.attributes
                FROM drive e
                CROSS JOIN LATERAL (
                    SELECT * FROM states_raw s
                    WHERE s.metadata_id = e.id
                ) s
            """
            definition = f"{view} AS {body}"
            # Left alone when it already reads this: replacing it takes an
            # exclusive lock on the view, which waits for every query running
            # through it and holds up every query that comes after (#122).
            if await self._view_is_current(conn, view, body):
                _LOGGER.debug(
                    "[writer._init_states_view] View '%s' is up to date",
                    self.table_name_states,
                )
                self._clear_issue(ISSUE_VIEW_FAILED)
                return
            # Replaced in place, not dropped: privileges belong to the view
            # itself, so a DROP took every GRANT a user had made on it with it
            # — and, through CASCADE, every view of theirs built on it — on
            # each restart. Each attempt gets a savepoint, as in
            # `_init_states_function`.
            try:
                async with conn.transaction():
                    await conn.execute(f"CREATE OR REPLACE VIEW {definition}")
            except Exception as e:
                # Only a view that exists can be in use. It keeps working as
                # it is, and the next start replaces it.
                if _is_lock_timeout(e):
                    _LOGGER.warning(
                        "[writer._init_states_view] The '%s' view is in use by "
                        "another session; it is left as it is and replaced at "
                        "the next start.",
                        self.table_name_states,
                    )
                    self._clear_issue(ISSUE_VIEW_FAILED)
                    return
                # 42P16: the existing view has other columns than these, which
                # CREATE OR REPLACE cannot drop, rename or retype. Only then is
                # it dropped, and its grants with it.
                if getattr(e, "sqlstate", None) != "42P16":
                    raise
                _LOGGER.warning(
                    "[writer._init_states_view] The existing '%s' view has "
                    "other columns than Scribe's and is recreated: %s. Grants "
                    "on it, and views built on it, are lost.",
                    self.table_name_states,
                    e,
                )
                async with conn.transaction():
                    await conn.execute(f"DROP VIEW IF EXISTS {view} CASCADE;")
                    await conn.execute(f"CREATE VIEW {definition}")
            self._clear_issue(ISSUE_VIEW_FAILED)
        except Exception as e:
            _LOGGER.error(
                "[writer._init_states_view] Failed to create view '%s' over 'states_raw': %s (%s)",
                self.table_name_states,
                e,
                type(e).__name__,
                exc_info=True,
            )
            # States keep being recorded into states_raw, but every query,
            # dashboard and example in the documentation goes through this
            # view: without it the history looks lost.
            self._report_issue(
                ISSUE_VIEW_FAILED,
                "view_failed",
                {
                    "view": self.table_name_states,
                    "error": f"{e} ({type(e).__name__})",
                },
                severity=ir.IssueSeverity.ERROR,
            )

    async def _view_is_current(self, conn, view: str, body: str) -> bool:
        """Whether `view` already reads `body`, so replacing it changes nothing.

        Each start used to replace Scribe's views so that a new definition
        reaches existing installations, and almost every time it was the same
        one. Comparing the SQL text would not work: PostgreSQL keeps a parsed
        query, not the text. So `body` is turned into a temporary view, and
        both are printed back by `pg_get_viewdef` — the same printer, in the
        same session, so an unchanged definition prints identically. The
        temporary view only takes shared locks, and is rolled back.

        Any failure — no TEMP privilege, no such view — reads as False, and
        the view is replaced as before.
        """
        current = False
        try:
            async with conn.transaction():
                await conn.execute(f"CREATE TEMPORARY VIEW scribe_view_probe AS {body}")
                current = bool(
                    await conn.fetchval(
                        "SELECT pg_get_viewdef(to_regclass($1)) = "
                        "pg_get_viewdef('pg_temp.scribe_view_probe'::regclass)",
                        view,
                    )
                )
                raise _ProbeDone
        except _ProbeDone:
            pass
        except Exception as e:
            _LOGGER.debug(
                "[writer._view_is_current] Could not compare %s with its "
                "definition: %s (%s)",
                view,
                e,
                type(e).__name__,
            )
            return False
        return current

    async def _init_states_function(self, conn):
        """Create `<states>_for(entity_id)`, for the queries the view cannot make fast.

        `states` resolves `entity_id` through a materialized lateral join, the
        only shape that keeps segment pruning alive (see `_init_states_view`).
        What that shape costs is where the filter on `entity_id` ends up: above
        the join. "The last value this entity had before that moment" —
        `ORDER BY time DESC LIMIT 1` — then reads and sorts the whole history
        of every entity before the LIMIT throws all of it away. Measured on two
        years of history (48 M rows, 101 chunks): 4.2 s for one row, and it
        grows with the database.

        PostgreSQL inlines a one-statement SQL function into the query that
        calls it, so `states_for('sensor.x')` plans as if the `metadata_id` had
        been written out by hand: the filter and the LIMIT reach `states_raw`
        itself, TimescaleDB walks the chunks newest-first and stops at the
        first row that matches. The same query, same database: 20 ms.

        Suggested in #97 by @sithmein, who wrote the function.

        Table names are qualified inside the body: unlike a view, a SQL
        function stores its body as text and resolves those names against the
        `search_path` of whoever calls it.
        """
        function = self._qualified(f"{self.table_name_states}_for")
        statement = f"""
            CREATE OR REPLACE FUNCTION {function}(p_entity_id TEXT)
            RETURNS TABLE (
                "time" TIMESTAMPTZ,
                entity_id TEXT,
                state TEXT,
                value DOUBLE PRECISION,
                attributes JSONB
            )
            LANGUAGE sql
            STABLE
            PARALLEL SAFE
            AS $fn$
                -- Every reference is qualified: the output columns declared
                -- above are in scope here, and an unqualified `state` or
                -- `value` would be ambiguous.
                SELECT s.time, p_entity_id, s.state, s.value, s.attributes
                FROM {self._qualified("states_raw")} s
                WHERE s.metadata_id = (
                    SELECT e.id
                    FROM {self._qualified("entities")} e
                    WHERE e.entity_id = p_entity_id
                )
            $fn$;
        """
        _LOGGER.debug(
            "[writer._init_states_function] Creating/Replacing function '%s_for'",
            self.table_name_states,
        )
        try:
            # Every attempt gets a savepoint of its own. `_create_tables` runs
            # in one transaction, and a statement that fails inside it aborts
            # the whole thing — a function that cannot be created would then
            # take the `events` table down with it.
            try:
                async with conn.transaction():
                    await conn.execute(statement)
            except Exception as e:
                # 42P13: something already answers to that name and argument
                # with different output columns — a function an earlier Scribe
                # created. CREATE OR REPLACE cannot change them; dropping it
                # first can. Only this one error is worth a second attempt.
                if getattr(e, "sqlstate", None) != "42P13":
                    raise
                _LOGGER.info(
                    "[writer._init_states_function] Replacing an earlier "
                    "'%s_for' whose columns differ",
                    self.table_name_states,
                )
                async with conn.transaction():
                    await conn.execute(
                        f"DROP FUNCTION IF EXISTS {function}(TEXT) CASCADE"
                    )
                    await conn.execute(statement)
        except Exception as e:
            # Nothing depends on it: states are recorded as usual, and the
            # view answers every query it ever did — just slowly for this one
            # pattern. A Repairs card would be more alarm than the loss is
            # worth, and the cause (privileges on the schema) already has one
            # if it stopped the view too.
            _LOGGER.warning(
                "[writer._init_states_function] Could not create the '%s_for' "
                "function: %s (%s). Queries through the '%s' view still work; "
                "the ones asking for the latest value before a point in time "
                "will be slow.",
                self.table_name_states,
                e,
                type(e).__name__,
                self.table_name_states,
            )

    async def _init_events_table(self, conn):
        """Initialize events table."""
        _LOGGER.debug(
            "[writer._init_events_table] Creating table %s if not exists",
            self.table_name_events,
        )
        await conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.table_name_events} (
                time TIMESTAMPTZ NOT NULL,
                event_type TEXT NOT NULL,
                event_data JSONB,
                origin TEXT,
                context_id TEXT,
                context_user_id TEXT,
                context_parent_id TEXT
            );
        """)
        # Looked up first: `IF NOT EXISTS` only checks the name after taking
        # its lock on the table, and at every start that is a wait for nothing.
        index = self._qualified(f"{self.table_name_events}_type_time_idx")
        if await conn.fetchval(f"SELECT to_regclass('{index}') IS NULL"):
            await conn.execute(f"""
                CREATE INDEX IF NOT EXISTS {self.table_name_events}_type_time_idx
                ON {self.table_name_events} (event_type, time DESC);
            """)

    async def _init_users_table(self, conn):
        """Initialize users table."""
        _LOGGER.debug("[writer._init_users_table] Creating table users if not exists")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id TEXT PRIMARY KEY,
                name TEXT,
                is_owner BOOLEAN,
                is_active BOOLEAN,
                system_generated BOOLEAN,
                group_ids JSONB
            );
        """)

    async def write_users(self, users: list[dict]):
        """Write users to the database (upsert)."""
        if not self._pool or not users:
            return

        _LOGGER.debug(
            "[writer.write_users] Writing %d users to database...", len(users)
        )
        try:
            # Sanitize text fields (ensure string, remove null bytes)
            text_fields = ["user_id", "name"]
            for user in users:
                for field in text_fields:
                    if user.get(field) is not None:
                        user[field] = str(user[field]).replace("\0", "")
                if user.get("group_ids"):
                    user["group_ids"] = self._sanitize_obj(user["group_ids"])

            rows = [
                (
                    u.get("user_id"),
                    u.get("name"),
                    u.get("is_owner"),
                    u.get("is_active"),
                    u.get("system_generated"),
                    u.get("group_ids"),
                )
                for u in users
            ]

            await self._execute_many(
                """
                INSERT INTO users (user_id, name, is_owner, is_active, system_generated, group_ids)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (user_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    is_owner = EXCLUDED.is_owner,
                    is_active = EXCLUDED.is_active,
                    system_generated = EXCLUDED.system_generated,
                    group_ids = EXCLUDED.group_ids;
            """,
                rows,
            )
            _LOGGER.debug("[writer.write_users] Users written successfully")
        except Exception as e:
            _LOGGER.error(
                "[writer.write_users] Error writing %d users: %s (%s)",
                len(users),
                e,
                type(e).__name__,
                exc_info=True,
            )

    async def _init_entities_table(self, conn):
        """Initialize entities table."""
        _LOGGER.debug(
            "[writer._init_entities_table] Creating table entities if not exists"
        )

        await conn.execute("""
            CREATE TABLE IF NOT EXISTS entities (
                id SERIAL PRIMARY KEY,
                entity_id TEXT UNIQUE,
                unique_id TEXT,
                platform TEXT,
                domain TEXT,
                name TEXT,
                device_id TEXT,
                area_id TEXT,
                capabilities JSONB
            );
        """)

        # Index for entity lookup by entity_id (UNIQUE constraint already creates an index)
        # await conn.execute("CREATE INDEX IF NOT EXISTS entities_entity_id_idx ON entities (entity_id)")

        # Populate Cache on startup
        try:
            rows = await conn.fetch("SELECT entity_id, id FROM entities")
            for row in rows:
                self._entity_id_map[row["entity_id"]] = row["id"]
                self._metadata_id_map[row["id"]] = row["entity_id"]
            _LOGGER.debug(
                "[writer._init_entities_table] Loaded %d entities into ID cache",
                len(self._entity_id_map),
            )
        except Exception as e:
            _LOGGER.warning(
                "[writer._init_entities_table] Failed to populate entity cache: %s (%s)",
                e,
                type(e).__name__,
            )

    def _sanitize_entity_rows(self, entities: list[dict]):
        """Strip null bytes from the text columns and flatten capabilities."""
        for entity in entities:
            for field in _ENTITY_COLUMNS[:-1]:
                if entity.get(field) is not None:
                    entity[field] = str(entity[field]).replace("\0", "")
            if entity.get("capabilities"):
                entity["capabilities"] = self._sanitize_obj(entity["capabilities"])

    async def write_entities(self, entities: list[dict]):
        """Sync entities: INSERT new rows, UPDATE only changed rows, skip identical ones.

        Avoids `INSERT ... ON CONFLICT DO UPDATE`, which burns a SERIAL id on every
        conflicting row even when no insert happens — causing the id sequence to
        balloon on each full registry resync.
        """
        if not self._pool or not entities:
            return

        _LOGGER.debug(
            "[writer.write_entities] Processing %d entities...", len(entities)
        )
        # Serialized with rename_entity: without this, a registry-sync task can
        # insert the destination row while a rename of the same entity is
        # in flight (HA fires registry events as concurrent tasks).
        await self._metadata_lock.acquire()
        try:
            self._sanitize_entity_rows(entities)

            entity_ids = [e["entity_id"] for e in entities if e.get("entity_id")]
            if not entity_ids:
                return

            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    existing_rows = await conn.fetch(
                        """
                        SELECT id, entity_id, unique_id, platform, domain, name,
                               device_id, area_id, capabilities
                        FROM entities WHERE entity_id = ANY($1)
                        """,
                        entity_ids,
                    )
                    existing = {r["entity_id"]: r for r in existing_rows}
                    to_insert, to_update = _partition_entities(entities, existing)

                    if to_insert:
                        inserted_rows = await conn.fetch(
                            """
                            INSERT INTO entities (entity_id, unique_id, platform, domain, name, device_id, area_id, capabilities)
                            SELECT * FROM unnest(
                                $1::text[], $2::text[], $3::text[], $4::text[],
                                $5::text[], $6::text[], $7::text[], $8::jsonb[]
                            )
                            ON CONFLICT (entity_id) DO NOTHING
                            RETURNING id, entity_id
                            """,
                            [t[0] for t in to_insert],
                            [t[1] for t in to_insert],
                            [t[2] for t in to_insert],
                            [t[3] for t in to_insert],
                            [t[4] for t in to_insert],
                            [t[5] for t in to_insert],
                            [t[6] for t in to_insert],
                            [t[7] for t in to_insert],
                        )
                        for r in inserted_rows:
                            self._entity_id_map[r["entity_id"]] = r["id"]
                            self._metadata_id_map[r["id"]] = r["entity_id"]

                    if to_update:
                        await conn.executemany(
                            """
                            UPDATE entities SET
                                unique_id = $2,
                                platform = $3,
                                domain = $4,
                                name = $5,
                                device_id = $6,
                                area_id = $7,
                                capabilities = $8
                            WHERE entity_id = $1
                            """,
                            to_update,
                        )

            _LOGGER.debug(
                "[writer.write_entities] Done: %d inserted, %d updated, %d unchanged (of %d total)",
                len(to_insert),
                len(to_update),
                len(entities) - len(to_insert) - len(to_update),
                len(entities),
            )
        except Exception as e:
            _LOGGER.error(
                "[writer.write_entities] Error syncing %d entities (sample=%s): %s (%s)",
                len(entities),
                [e.get("entity_id") for e in entities[:3]],
                e,
                type(e).__name__,
                exc_info=True,
            )
        finally:
            self._metadata_lock.release()

    async def _init_areas_table(self, conn):
        """Initialize areas table."""
        _LOGGER.debug("[writer._init_areas_table] Creating table areas if not exists")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS areas (
                area_id TEXT PRIMARY KEY,
                name TEXT,
                picture TEXT
            );
        """)

    async def write_areas(self, areas: list[dict]):
        """Write areas to the database (upsert)."""
        if not self._pool or not areas:
            return

        _LOGGER.debug(
            "[writer.write_areas] Writing %d areas to database...", len(areas)
        )
        try:
            text_fields = ["area_id", "name", "picture"]
            for area in areas:
                for field in text_fields:
                    if area.get(field) is not None:
                        area[field] = str(area[field]).replace("\0", "")

            rows = [(a.get("area_id"), a.get("name"), a.get("picture")) for a in areas]

            await self._execute_many(
                """
                INSERT INTO areas (area_id, name, picture)
                VALUES ($1, $2, $3)
                ON CONFLICT (area_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    picture = EXCLUDED.picture;
            """,
                rows,
            )
            _LOGGER.debug("[writer.write_areas] Areas written successfully")
        except Exception as exc:
            _LOGGER.error(
                "[writer.write_areas] Error writing %d areas: %s (%s)",
                len(areas),
                exc,
                type(exc).__name__,
                exc_info=True,
            )

    async def _init_devices_table(self, conn):
        """Initialize devices table."""
        _LOGGER.debug(
            "[writer._init_devices_table] Creating table devices if not exists"
        )
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS devices (
                device_id TEXT PRIMARY KEY,
                name TEXT,
                name_by_user TEXT,
                model TEXT,
                manufacturer TEXT,
                sw_version TEXT,
                area_id TEXT,
                primary_config_entry TEXT
            );
        """)

    async def write_devices(self, devices: list[dict]):
        """Write devices to the database (upsert)."""
        if not self._pool or not devices:
            return

        _LOGGER.debug(
            "[writer.write_devices] Writing %d devices to database...", len(devices)
        )

        try:
            text_fields = [
                "device_id",
                "name",
                "name_by_user",
                "model",
                "manufacturer",
                "sw_version",
                "area_id",
                "primary_config_entry",
            ]
            for device in devices:
                for field in text_fields:
                    if device.get(field) is not None:
                        device[field] = str(device[field]).replace("\0", "")

            rows = [
                (
                    d.get("device_id"),
                    d.get("name"),
                    d.get("name_by_user"),
                    d.get("model"),
                    d.get("manufacturer"),
                    d.get("sw_version"),
                    d.get("area_id"),
                    d.get("primary_config_entry"),
                )
                for d in devices
            ]

            await self._execute_many(
                """
                INSERT INTO devices (device_id, name, name_by_user, model, manufacturer, sw_version, area_id, primary_config_entry)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (device_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    name_by_user = EXCLUDED.name_by_user,
                    model = EXCLUDED.model,
                    manufacturer = EXCLUDED.manufacturer,
                    sw_version = EXCLUDED.sw_version,
                    area_id = EXCLUDED.area_id,
                    primary_config_entry = EXCLUDED.primary_config_entry;
            """,
                rows,
            )
            _LOGGER.debug("[writer.write_devices] Devices written successfully")
        except Exception as exc:
            _LOGGER.error(
                "[writer.write_devices] Error writing %d devices: %s (%s)",
                len(devices),
                exc,
                type(exc).__name__,
                exc_info=True,
            )

    async def _init_integrations_table(self, conn):
        """Initialize integrations table."""
        _LOGGER.debug(
            "[writer._init_integrations_table] Creating table integrations if not exists"
        )
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS integrations (
                entry_id TEXT PRIMARY KEY,
                domain TEXT,
                title TEXT,
                state TEXT,
                source TEXT
            );
        """)

    async def write_integrations(self, integrations: list[dict]):
        """Write integrations to the database (upsert)."""
        if not self._pool or not integrations:
            return

        _LOGGER.debug(
            "[writer.write_integrations] Writing %d integrations to database...",
            len(integrations),
        )
        try:
            text_fields = ["entry_id", "domain", "title", "state", "source"]
            for integration in integrations:
                for field in text_fields:
                    if integration.get(field) is not None:
                        integration[field] = str(integration[field]).replace("\0", "")

            rows = [
                (
                    i.get("entry_id"),
                    i.get("domain"),
                    i.get("title"),
                    i.get("state"),
                    i.get("source"),
                )
                for i in integrations
            ]

            await self._execute_many(
                """
                INSERT INTO integrations (entry_id, domain, title, state, source)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (entry_id) DO UPDATE SET
                    domain = EXCLUDED.domain,
                    title = EXCLUDED.title,
                    state = EXCLUDED.state,
                    source = EXCLUDED.source;
            """,
                rows,
            )
            _LOGGER.debug(
                "[writer.write_integrations] Integrations written successfully"
            )
        except Exception as exc:
            _LOGGER.error(
                "[writer.write_integrations] Error writing %d integrations: %s (%s)",
                len(integrations),
                exc,
                type(exc).__name__,
                exc_info=True,
            )

    async def _check_timescaledb_available(self) -> bool:
        """Warn once if the database is plain PostgreSQL.

        Scribe keeps working — the tables are ordinary ones — but chunking,
        compression and the size sensors all silently do nothing, which looks
        exactly like Scribe being broken rather than the extension missing.

        The answer is also what tells the hypertable steps whether a failure is
        worth reporting: on plain PostgreSQL they are *expected* to fail, and
        this issue already explains why.
        """
        try:
            async with self._pool.acquire() as conn:
                installed = await ensure_timescaledb(conn)
                await self._read_versions(conn)
        except Exception as e:
            _LOGGER.debug(
                "[writer._check_timescaledb_available] Extension check failed: %s (%s)",
                e,
                type(e).__name__,
            )
            return False

        if installed:
            self._clear_issue(ISSUE_NO_TIMESCALEDB)
            return True

        _LOGGER.warning(
            "[writer._check_timescaledb_available] TimescaleDB extension is not installed: "
            "history is recorded, but chunking and compression are unavailable."
        )
        self._report_issue(
            ISSUE_NO_TIMESCALEDB,
            "no_timescaledb",
            {"host": _safe_target(self.db_url)},
            severity=ir.IssueSeverity.WARNING,
        )
        return False

    async def _read_versions(self, conn):
        """Read what the server runs, and say when TimescaleDB is half updated.

        Updating TimescaleDB takes two steps: a new library on the server (a
        new image), then `ALTER EXTENSION timescaledb UPDATE` in each database.
        Without the second the database stays on the old version, and an old
        version on a newer PostgreSQL can break in ways nothing points at: up
        to 2.32.0, every background job is marked failed on 17.12 and 18.7.
        Scribe does not run the update: it must be the first statement of a
        session, needs the extension's owner, and is the administrator's call.
        """
        try:
            row = await conn.fetchrow(
                "SELECT current_setting('server_version') AS postgresql, "
                "(SELECT extversion FROM pg_extension "
                " WHERE extname = 'timescaledb') AS installed, "
                "(SELECT default_version FROM pg_available_extensions "
                " WHERE name = 'timescaledb') AS available"
            )
            self._postgresql_version = row["postgresql"]
            self._timescaledb_version = row["installed"]
            available = row["available"]
        except Exception as e:
            _LOGGER.debug(
                "[writer._read_versions] Could not read the versions: %s (%s)",
                e,
                type(e).__name__,
            )
            return

        _LOGGER.debug(
            "[writer._read_versions] PostgreSQL %s, TimescaleDB %s",
            self._postgresql_version,
            self._timescaledb_version or "not installed",
        )
        if self._timescaledb_version and available != self._timescaledb_version:
            _LOGGER.warning(
                "[writer._read_versions] The server provides TimescaleDB %s but "
                "Scribe's database still uses %s: connect to it with `psql -X` "
                "and run `ALTER EXTENSION timescaledb UPDATE;`.",
                available,
                self._timescaledb_version,
            )

    async def _init_hypertable(self, table_name, segment_by, retention: str = ""):
        """Initialize hypertable, compression and retention.

        Each operation is done in its own transaction to avoid
        'transaction aborted' errors when one operation fails.

        On plain PostgreSQL every step here is bound to fail, and
        `no_timescaledb` already explains that once: they are skipped rather
        than retried into the log at each start. Retention still runs, so a
        configured retention that cannot be applied is still reported.
        """
        if not self._has_timescaledb:
            self._clear_issue(ISSUE_NO_HYPERTABLE.format(table=table_name))
            self._clear_issue(ISSUE_NO_COMPRESSION.format(table=table_name))
            await self._apply_retention_policy(table_name, retention)
            return

        # Convert to hypertable
        try:
            _LOGGER.debug(
                "[writer._init_hypertable] Converting %s to hypertable (chunk=%s)...",
                table_name,
                self.chunk_interval,
            )
            async with self._pool.acquire() as conn:
                # Both values are parameters, not interpolated text. The table
                # name is validated, but `chunk_interval` is free-form user
                # input from YAML or the options flow — interpolated, a value
                # like "7 days'); DROP TABLE ...; --" closed the call and ran
                # whatever followed, since asyncpg's simple query protocol
                # executes every statement in the string. `_apply_chunk_interval`
                # already passed it as a parameter; this call did not.
                await conn.execute(
                    "SELECT create_hypertable($1::regclass, 'time', "
                    "chunk_time_interval => $2::text::interval, "
                    "if_not_exists => TRUE)",
                    table_name,
                    self.chunk_interval,
                )
        except Exception as e:
            _LOGGER.warning(
                "[writer._init_hypertable] Hypertable creation failed for %s (chunk=%s) — might not be TimescaleDB or already exists: %s (%s)",
                table_name,
                self.chunk_interval,
                e,
                type(e).__name__,
            )

        # Enable compression — only when the table does not already compress
        # this way: the ALTER takes an exclusive lock on the hypertable at
        # every start, for a change that is almost never one (#122).
        try:
            if await self._compression_configured(table_name, segment_by):
                _LOGGER.debug(
                    "[writer._init_hypertable] Compression already set up for %s",
                    table_name,
                )
            else:
                _LOGGER.debug(
                    "[writer._init_hypertable] Enabling compression for %s (segment_by=%s)...",
                    table_name,
                    segment_by,
                )
                async with self._pool.acquire() as conn:
                    await conn.execute(f"""
                        ALTER TABLE {table_name} SET (
                            timescaledb.compress,
                            timescaledb.compress_segmentby = '{segment_by}',
                            timescaledb.compress_orderby = 'time DESC'
                        );
                    """)
        except Exception as e:
            if _is_lock_timeout(e):
                _LOGGER.warning(
                    "[writer._init_hypertable] %s is in use by another session: "
                    "compression is set up at the next start.",
                    table_name,
                )
            else:
                _LOGGER.debug(
                    "[writer._init_hypertable] Compression enable failed for %s: %s (%s)",
                    table_name,
                    e,
                    type(e).__name__,
                )

        # Chunk size and compression policy, kept in sync with the settings
        await self._apply_chunk_interval(table_name)
        await self._apply_compression_policy(table_name)

        # Report what the database *ended up with*, not what was attempted:
        # every step above swallows its own error, and a table that silently
        # stayed a plain one grows several times faster than the user expects.
        await self._verify_storage_features(table_name)

        # Retention (drops chunks) — always last, and reported to the user
        # when it fails, unlike the best-effort steps above.
        await self._apply_retention_policy(table_name, retention)

    async def _compression_configured(self, table_name: str, segment_by: str) -> bool:
        """Whether the table already compresses as `_init_hypertable` sets it.

        Segmented by `segment_by` alone, ordered by `time` descending alone.
        Anything else — compression off, other columns, a catalog this
        TimescaleDB does not have — reads as False, and the ALTER runs.
        """
        # `compression_settings` is deprecated and announced for removal; the
        # view that replaces it only exists since TimescaleDB 2.18.
        for settings_sql in (_COLUMNSTORE_SETTINGS_SQL, _COMPRESSION_SETTINGS_SQL):
            try:
                return bool(
                    await self._fetchval(
                        settings_sql, table_name, self.active_schema, segment_by
                    )
                )
            except asyncpg.UndefinedTableError:
                continue
            except Exception as e:
                _LOGGER.debug(
                    "[writer._compression_configured] %s: could not read the "
                    "compression settings: %s (%s)",
                    table_name,
                    e,
                    type(e).__name__,
                )
                return False
        return False

    async def _verify_storage_features(self, table_name: str):
        """Check that chunking and compression are actually in place.

        Only called when TimescaleDB is installed, so a missing feature here
        means something specific went wrong — most often that the Scribe
        database user does not own the table it is writing to.
        """
        hypertable_issue = ISSUE_NO_HYPERTABLE.format(table=table_name)
        compression_issue = ISSUE_NO_COMPRESSION.format(table=table_name)

        try:
            is_hypertable = await self._fetchval(
                "SELECT EXISTS (SELECT FROM timescaledb_information.hypertables "
                "WHERE hypertable_name = $1 AND hypertable_schema = $2)",
                table_name,
                self.active_schema,
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer._verify_storage_features] %s: could not verify: %s (%s)",
                table_name,
                e,
                type(e).__name__,
            )
            return

        if not is_hypertable:
            _LOGGER.warning(
                "[writer._verify_storage_features] %s is not a hypertable although "
                "TimescaleDB is installed: no chunking, no compression, no retention.",
                table_name,
            )
            self._report_issue(
                hypertable_issue,
                "no_hypertable",
                {"table": table_name},
                severity=ir.IssueSeverity.WARNING,
            )
            # Compression is a property of a hypertable: reporting its absence
            # too would just be the same problem said twice.
            self._clear_issue(compression_issue)
            return

        self._clear_issue(hypertable_issue)

        try:
            has_policy = await self._fetchval(
                "SELECT EXISTS (SELECT FROM timescaledb_information.jobs "
                "WHERE proc_name = 'policy_compression' "
                "AND hypertable_name = $1 AND hypertable_schema = $2)",
                table_name,
                self.active_schema,
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer._verify_storage_features] %s: could not verify the "
                "compression policy: %s (%s)",
                table_name,
                e,
                type(e).__name__,
            )
            return

        if has_policy:
            self._clear_issue(compression_issue)
            return

        _LOGGER.warning(
            "[writer._verify_storage_features] %s has no compression policy: "
            "history is chunked but never compressed, and the database will grow "
            "several times larger than it needs to.",
            table_name,
        )
        self._report_issue(
            compression_issue,
            "no_compression",
            {"table": table_name, "compress_after": self.compress_after},
            severity=ir.IssueSeverity.WARNING,
        )

    async def _apply_chunk_interval(self, table_name: str):
        """Keep the hypertable's chunk size in sync with `chunk_time_interval`.

        `create_hypertable(..., if_not_exists => TRUE)` silently ignores its
        arguments once the table exists, so before this the setting only ever
        applied on the very first start — changing it later did nothing while
        the log claimed otherwise.

        Only *future* chunks are affected; chunks already written keep the span
        they were created with. Nothing is rewritten, moved or lost.
        """
        try:
            # NULL when the relation is not a hypertable (plain PostgreSQL):
            # fetchval returns None and there is nothing to keep in sync.
            unchanged = await self._fetchval(
                """
                SELECT time_interval = $2::text::interval
                FROM timescaledb_information.dimensions
                WHERE hypertable_name = $1 AND hypertable_schema = $3
                  AND column_name = 'time'
                """,
                table_name,
                self.chunk_interval,
                self.active_schema,
            )
            if unchanged is None or unchanged:
                return

            await self._execute(
                "SELECT set_chunk_time_interval($1::regclass, $2::text::interval)",
                table_name,
                self.chunk_interval,
            )
            _LOGGER.info(
                "[writer._apply_chunk_interval] %s: chunk size is now %s — this "
                "applies to new chunks; existing ones keep their current span",
                table_name,
                self.chunk_interval,
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer._apply_chunk_interval] %s: could not set chunk interval "
                "'%s': %s (%s)",
                table_name,
                self.chunk_interval,
                e,
                type(e).__name__,
            )

    async def _apply_compression_policy(self, table_name: str):
        """Keep the compression policy in sync with `compress_after`.

        `add_compression_policy(..., if_not_exists => TRUE)` skips a policy that
        already exists, *including* one with a different interval, so the value
        used to be frozen at whatever the first start created. Replacing the
        policy is not destructive: chunks already compressed stay compressed,
        and the policy only decides when the next ones are.
        """
        try:
            current = await self._fetchval(
                """
                SELECT config ->> 'compress_after'
                FROM timescaledb_information.jobs
                WHERE proc_name = 'policy_compression'
                  AND hypertable_name = $1 AND hypertable_schema = $2
                """,
                table_name,
                self.active_schema,
            )

            if current is not None:
                unchanged = await self._fetchval(
                    "SELECT $1::text::interval = $2::text::interval",
                    current,
                    self.compress_after,
                )
                if unchanged:
                    return
                await self._execute(
                    "SELECT remove_compression_policy($1::regclass, if_exists => true)",
                    table_name,
                )

            await self._execute(
                "SELECT add_compression_policy($1::regclass, $2::text::interval)",
                table_name,
                self.compress_after,
            )
            _LOGGER.info(
                "[writer._apply_compression_policy] %s: chunks are compressed "
                "once they are older than %s",
                table_name,
                self.compress_after,
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer._apply_compression_policy] %s: could not apply "
                "compression policy '%s': %s (%s)",
                table_name,
                self.compress_after,
                e,
                type(e).__name__,
            )

    async def _apply_retention_policy(self, table_name: str, retention: str):
        """Keep the table's retention policy in sync with the configured value.

        Scribe owns the retention policy on its own tables: an empty setting
        means no policy, so one found there is removed — otherwise clearing the
        field in the UI would leave chunks being dropped with no way back.

        A retention policy *deletes history*, so a failure here is surfaced in
        Repairs rather than logged and forgotten: the user asked for a
        bounded database and needs to know they did not get one.
        """
        issue_id = ISSUE_RETENTION_FAILED.format(table=table_name)

        try:
            if retention:
                _validate_interval(retention)
        except ValueError as e:
            _LOGGER.error(
                "[writer._apply_retention_policy] %s: refusing to apply retention: %s",
                table_name,
                e,
            )
            self._report_issue(
                issue_id,
                "retention_failed",
                {"table": table_name, "retention": retention, "error": str(e)},
                severity=ir.IssueSeverity.ERROR,
            )
            return

        try:
            # `drop_after` is what the policy was created with; comparing as an
            # interval avoids re-creating the job on every restart just because
            # TimescaleDB spells "1 month" as "1 mon".
            current = await self._fetchval(
                """
                SELECT config ->> 'drop_after'
                FROM timescaledb_information.jobs
                WHERE proc_name = 'policy_retention'
                  AND hypertable_name = $1 AND hypertable_schema = $2
                """,
                table_name,
                self.active_schema,
            )

            if not retention:
                if current:
                    _LOGGER.warning(
                        "[writer._apply_retention_policy] %s: removing the existing retention policy (was dropping chunks older than %s) — no retention is configured in Scribe",
                        table_name,
                        current,
                    )
                    await self._execute(
                        f"SELECT remove_retention_policy('{table_name}', if_exists => true)"
                    )
                self._clear_issue(issue_id)
                return

            if current:
                # Cast through text: with a bare `$1::interval` asyncpg infers
                # an interval parameter and rejects the string outright.
                unchanged = await self._fetchval(
                    "SELECT $1::text::interval = $2::text::interval",
                    current,
                    retention,
                )
                if unchanged:
                    _LOGGER.debug(
                        "[writer._apply_retention_policy] %s: retention policy already set to %s",
                        table_name,
                        retention,
                    )
                    self._clear_issue(issue_id)
                    return
                await self._execute(
                    f"SELECT remove_retention_policy('{table_name}', if_exists => true)"
                )

            await self._execute(
                f"SELECT add_retention_policy('{table_name}', INTERVAL '{retention}')"
            )
            _LOGGER.warning(
                "[writer._apply_retention_policy] %s: retention policy set — data older than %s will be DELETED permanently",
                table_name,
                retention,
            )
            self._clear_issue(issue_id)

        except Exception as e:
            if not retention:
                # Nothing configured means nothing to remove, so failing to
                # even look is not a problem worth a line: on plain
                # PostgreSQL `timescaledb_information` does not exist, and
                # neither does any policy.
                _LOGGER.debug(
                    "[writer._apply_retention_policy] %s: no retention configured, "
                    "and no policy could be inspected: %s (%s)",
                    table_name,
                    e,
                    type(e).__name__,
                )
                return

            _LOGGER.error(
                "[writer._apply_retention_policy] %s: could not apply retention '%s': %s (%s)",
                table_name,
                retention,
                e,
                type(e).__name__,
                exc_info=True,
            )
            self._report_issue(
                issue_id,
                "retention_failed",
                {
                    "table": table_name,
                    "retention": retention,
                    "error": f"{e} ({type(e).__name__})",
                },
                severity=ir.IssueSeverity.ERROR,
            )

    # ------------------------------------------------------------------
    # Sanitization
    # ------------------------------------------------------------------

    def _sanitize_scalar(self, obj: Any) -> Any:
        """Sanitize a single value, or return `_NOT_SCALAR` for a container.

        Split out from `_sanitize_obj` so each half reads as one decision:
        what a leaf becomes, and how a tree is walked.
        """
        if obj is None or isinstance(obj, (bool, int)):
            return obj

        if isinstance(obj, (dt_datetime, date)):
            return obj

        if isinstance(obj, float):
            # jsonb has no way to spell inf/nan, and asyncpg raises on them.
            return None if (math.isinf(obj) or math.isnan(obj)) else obj

        # Numbers PostgreSQL hands back in types JSON has no room for.
        # `numeric` arrives as Decimal — from EXTRACT(EPOCH …), avg() and any
        # ::numeric — and `interval` as timedelta. Both used to end up as
        # strings here and as an unserializable response from `scribe.query`;
        # as numbers they are usable in a template either way.
        if isinstance(obj, Decimal):
            return float(obj)

        if isinstance(obj, timedelta):
            return obj.total_seconds()

        if isinstance(obj, str):
            if "\0" in obj:
                _LOGGER.warning(
                    "[writer._sanitize_obj] Sanitized string containing null byte: %r",
                    obj,
                )
                return obj.replace("\0", "")
            return obj

        return _NOT_SCALAR

    def _sanitize_obj(self, obj: Any, depth: int = 0) -> Any:
        try:
            scalar = self._sanitize_scalar(obj)
            if scalar is not _NOT_SCALAR:
                return scalar

            # Past the depth guard every remaining case falls through to
            # str(obj): a structure this deep is either cyclic or not worth
            # walking, and recursing further risks the stack.
            if depth <= 100:
                if isinstance(obj, dict):
                    return {
                        _sanitize_key(k): self._sanitize_obj(v, depth + 1)
                        for k, v in obj.items()
                    }
                if isinstance(obj, (list, tuple)):
                    values = [self._sanitize_obj(v, depth + 1) for v in obj]
                    return tuple(values) if isinstance(obj, tuple) else values

                # Non-JSON-native types: convert to something the upstream
                # JSONEncoder can handle. Dataclasses → dict (preserves field
                # names), everything else (UUIDs, integration-specific objects
                # like TargetChannelInfo, …) → str. Without this, json.dumps
                # crashes on the whole batch — see issue #35.
                if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
                    return self._sanitize_obj(dataclasses.asdict(obj), depth + 1)

            return str(obj)
        except Exception as e:
            _LOGGER.error(
                "[writer._sanitize_obj] Error sanitizing object (type=%s, depth=%d): %s (%s)",
                type(obj).__name__,
                depth,
                e,
                type(e).__name__,
                exc_info=True,
            )
            return str(obj)

    # ------------------------------------------------------------------
    # Flush / write batch
    # ------------------------------------------------------------------

    def _warn_if_buffer_full(self):
        """Say so when a disconnection has filled the buffer.

        Without this the queue silently drops its oldest items once it reaches
        `max_queue_size`, and the only visible sign of a long outage would be
        a hole in the history.
        """
        if len(self._queue) < self.max_queue_size:
            return
        _LOGGER.warning(
            "[writer._run] Buffer full while the database is unreachable: queue size %d (max=%d) — oldest items are being dropped",
            len(self._queue),
            self.max_queue_size,
        )
        self._report_issue(
            ISSUE_BUFFER_FULL,
            "buffer_full",
            {"max_queue_size": str(self.max_queue_size)},
            severity=ir.IssueSeverity.ERROR,
        )

    def _prune_rate_history(self):
        """Drop rate samples older than the 60-second window they average over."""
        now = time.time()
        while self._states_history and now - self._states_history[0][0] > 60:
            self._states_history.popleft()
        while self._events_history and now - self._events_history[0][0] > 60:
            self._events_history.popleft()

    def _split_batch(self, batch_items):
        """Sanitize a batch and split it into states and events.

        Runs in an executor: sanitizing is pure CPU work over every value of
        every item, and doing it on the event loop stalls Home Assistant.
        """
        states_res = []
        events_res = []

        for item in (self._sanitize_obj(i) for i in batch_items):
            if item["type"] == "state":
                fields = ("entity_id", "state", *STATE_CONTEXT_COLUMNS)
                target = states_res
            elif item["type"] == "event":
                fields = (
                    "event_type",
                    "origin",
                    "context_id",
                    "context_user_id",
                    "context_parent_id",
                )
                target = events_res
            else:
                continue

            for field in fields:
                if item.get(field) is not None:
                    item[field] = str(item[field]).replace("\0", "")
            target.append(item)

        return states_res, events_res

    async def _resolve_state_metadata_ids(self, states_data):
        """Turn queued states into the rows COPY writes, resolving their entity.

        Must run under `_metadata_lock`: a concurrent rename may move or delete
        a metadata_id, and the COPY that follows would strand its rows.

        The queued items are read, never written: a failed COPY re-buffers those
        very dicts, and an earlier version resolved them by popping `entity_id`
        off each one — which made every state of the retry unresolvable, dropped
        as "unknown entity" on the way back in. Building the rows here instead
        of copying each dict also keeps the batch allocation-free.
        """
        eids = {s["entity_id"] for s in states_data if "entity_id" in s}
        if eids:
            await self._ensure_metadata_ids(list(eids))

        # Decided once for the whole batch, and read back by `_copy_batch` from
        # the rows themselves: a reconnection can settle the columns again
        # between the two.
        with_context = self._state_context_columns

        # states_raw is keyed by (metadata_id, time). Home Assistant can emit
        # two states for one entity at the same instant — a restored state
        # alongside a live one, or a force_update — and COPY has no ON CONFLICT,
        # so a single duplicate would abort the whole batch. Since the batch
        # would then be re-buffered and fail again on every retry, that is a
        # permanent stall, not a hiccup. Keying by (metadata_id, time) keeps the
        # last state seen for each.
        rows = {}
        skipped = 0
        for state in states_data:
            eid = state.get("entity_id")
            metadata_id = self._entity_id_map.get(eid) if eid else None
            if metadata_id is None:
                skipped += 1
                _LOGGER.warning(
                    "[writer._flush] Skipping state for unknown entity_id: %r (not in cache — INSERT into entities may have failed)",
                    eid,
                )
                continue
            when = state["time"]
            row = (
                when,
                metadata_id,
                state.get("state"),
                state.get("value"),
                state.get("attributes"),
            )
            if with_context:
                row += tuple(state.get(column) for column in STATE_CONTEXT_COLUMNS)
            rows[(metadata_id, when)] = row

        dropped = len(states_data) - skipped - len(rows)
        if dropped:
            _LOGGER.debug(
                "[writer._flush] Dropped %d state(s) sharing a "
                "(metadata_id, time) key within the batch",
                dropped,
            )
        return list(rows.values())

    async def _copy_batch(self, state_rows, events_data):
        """Write both halves of a batch in one transaction.

        `state_rows` are already the tuples COPY takes (see
        `_resolve_state_metadata_ids`); events still carry their dicts, since
        nothing has to be resolved for them.
        """
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                if state_rows:
                    # The context columns are named only when the rows carry
                    # them. Otherwise they are left out, and a database that
                    # has them from an earlier start fills them with NULL.
                    columns = (_STATE_COLUMNS + STATE_CONTEXT_COLUMNS)[
                        : len(state_rows[0])
                    ]
                    await self._copy_records(
                        conn=conn,
                        table_name="states_raw",
                        columns=list(columns),
                        records=state_rows,
                        conflict_target="metadata_id, time",
                    )
                if events_data:
                    await self._copy_records(
                        conn=conn,
                        table_name=self.table_name_events,
                        columns=[
                            "time",
                            "event_type",
                            "event_data",
                            "origin",
                            "context_id",
                            "context_user_id",
                            "context_parent_id",
                        ],
                        records=[
                            (
                                e["time"],
                                e["event_type"],
                                e.get("event_data"),
                                e.get("origin"),
                                e.get("context_id"),
                                e.get("context_user_id"),
                                e.get("context_parent_id"),
                            )
                            for e in events_data
                        ],
                    )

    def _record_flush_success(self, states_written, events_written, duration):
        """Update the counters and retire whatever a previous failure raised."""
        self._states_written += states_written
        self._events_written += events_written

        now = time.time()
        self._states_history.append((now, states_written))
        self._events_history.append((now, events_written))
        self._last_write_duration = duration

        if not self._connected:
            _LOGGER.info(
                "[writer._flush] Database connection restored. Flushed %d states and %d events.",
                states_written,
                events_written,
            )

        self._connected = True
        self._last_error = None

        if self._consecutive_flush_failures:
            self._consecutive_flush_failures = 0
            self._clear_issue(ISSUE_WRITE_FAILING)
            self._clear_issue(ISSUE_DB_UNREACHABLE)
        if len(self._queue) < self.max_queue_size:
            self._clear_issue(ISSUE_BUFFER_FULL)
        # Every other issue retires itself once the condition is gone, and the
        # README says so. This one did not: a single drop left the card up for
        # the life of the Home Assistant process, long after writing recovered.
        # What was lost stays in the log and in the diagnostics counter, which
        # is where a past event belongs — the Repairs panel is for conditions
        # that are still true.
        self._clear_issue(ISSUE_DATA_DROPPED)

    def _handle_flush_failure(self, batch, message, detail):
        """Keep a batch that could not be written, or account for dropping it.

        Both failure paths land here on purpose. They used to be written twice,
        and the server-side one — the very case buffering exists for, a full
        disk or a revoked grant — logged "Buffering N items" while dropping
        them: the re-buffering line was only ever in the other branch.
        """
        self._connected = False
        self._last_error = message
        self._note_flush_failure(detail)

        if not self.buffer_on_failure:
            self._dropped_events += len(batch)
            _LOGGER.warning(
                "[writer._flush] Dropped %d items (buffering disabled, total dropped since start=%d)",
                len(batch),
                self._dropped_events,
            )
            self._report_issue(
                ISSUE_DATA_DROPPED,
                "data_dropped",
                {"dropped": str(self._dropped_events)},
                severity=ir.IssueSeverity.ERROR,
            )
            return

        _LOGGER.warning(
            "[writer._flush] Buffering %d items due to a write failure. Current queue size: %d/%d",
            len(batch),
            len(self._queue),
            self.max_queue_size,
        )
        self._queue = deque(batch + list(self._queue), maxlen=self.max_queue_size)

        if len(self._queue) == self.max_queue_size:
            _LOGGER.warning(
                "[writer._flush] Buffer full! Queue size: %d (max=%d) — oldest items will be dropped",
                len(self._queue),
                self.max_queue_size,
            )
            # From here on history is being lost, silently.
            self._report_issue(
                ISSUE_BUFFER_FULL,
                "buffer_full",
                {"max_queue_size": str(self.max_queue_size)},
                severity=ir.IssueSeverity.ERROR,
            )

    async def _flush(self):
        """Flush the queue to the database."""
        try:
            self._flush_pending = False  # Reset flag immediately

            # Prune first, so the rolling window stays honest even while idle.
            self._prune_rate_history()

            if not self._queue:
                return

            # Held from the drain through the COPY, and through re-buffering
            # on failure. A rename moves or deletes metadata_ids, so it must
            # not land between resolution and COPY (the rows would be stranded
            # under a deleted id); and it rewrites the entity_id of the states
            # still queued under the old name, so it must not land between
            # the drain and resolution either — those states would resolve by
            # a name that no longer exists and start a new, registry-less row.
            async with self._metadata_lock:
                await self._flush_locked()
        except Exception as e:
            _LOGGER.error(
                "[writer._flush] Critical error in flush routine: %s (%s)",
                e,
                type(e).__name__,
                exc_info=True,
            )

    async def _flush_locked(self):
        """Drain the queue and write it. Runs under `_metadata_lock`."""
        # Checked again: another flush may have drained it while this one
        # waited for the lock.
        if not self._queue:
            return

        # Swap queue - drain the deque
        batch = list(self._queue)
        self._queue.clear()

        start_time = time.time()

        try:
            states_data, events_data = await self.hass.async_add_executor_job(
                self._split_batch, batch
            )
            if states_data:
                states_data = await self._resolve_state_metadata_ids(states_data)
            await self._copy_batch(states_data, events_data)

            self._record_flush_success(
                len(states_data), len(events_data), time.time() - start_time
            )

        except asyncpg.PostgresError as e:
            msg = str(e).split("\n", maxsplit=1)[0]
            sqlstate = getattr(e, "sqlstate", None)
            _LOGGER.error(
                "[writer._flush] PostgreSQL error during flush (type=%s, sqlstate=%s, batch_size=%d): %s",
                type(e).__name__,
                sqlstate,
                len(batch),
                msg,
                exc_info=True,
            )
            self._handle_flush_failure(batch, msg, f"{msg} (sqlstate={sqlstate})")

        except Exception as e:
            _LOGGER.error(
                "[writer._flush] Unexpected error flushing batch (batch_size=%d): %s (%s)",
                len(batch),
                e,
                type(e).__name__,
                exc_info=True,
            )
            self._handle_flush_failure(batch, str(e), f"{e} ({type(e).__name__})")

    # ------------------------------------------------------------------
    # Entity rename
    # ------------------------------------------------------------------

    def _classify_rename_collision(self, occ, src):
        """Decide what the occupant of the destination name is.

        Returns ``(merge_reason, occupant_live_entity_id)``. A merge_reason of
        None means refuse: the occupant is a *different* live entity, or its
        registry coordinates are incomplete so its death cannot be proven — and
        a partial row (one `_ensure_metadata_ids` created before the registry
        sync filled it in) would resolve to nothing while its entity is very
        much alive.
        """
        occupant_live_eid = None
        provable = occ["unique_id"] and occ["domain"] and occ["platform"]
        if provable:
            occupant_live_eid = er.async_get(self.hass).async_get_entity_id(
                occ["domain"], occ["platform"], occ["unique_id"]
            )

        if occ["unique_id"] and occ["unique_id"] == src["unique_id"]:
            # Self-collision: both rows carry the same unique_id, so they are
            # two rows for ONE entity — a concurrent metadata sync inserted the
            # destination row before this rename ran. Merging is unconditionally
            # safe. (The live registry cannot tell this case apart from a
            # different entity legitimately living at the destination: in both,
            # the occupant's unique_id resolves to new_entity_id. Only the
            # stored unique_ids distinguish them.) The _metadata_lock prevents
            # new occurrences; this heals rows left by earlier versions.
            return (
                "self-collision (row created by a concurrent metadata sync)",
                occupant_live_eid,
            )

        if occupant_live_eid is not None or not provable:
            return None, occupant_live_eid

        # Provably dead orphan: reuse it (typical case: the same device
        # re-added with a new unique_id).
        return "dead orphan", occupant_live_eid

    async def _take_over_occupied_name(self, conn, old_entity_id, new_entity_id):
        """Resolve a rename whose destination name is already taken.

        Returns ``(merge_reason, merged_rows, dropped_rows)`` once the
        destination belongs to the renamed entity, or ``None`` when the rename
        is refused — in which case nothing has been modified.
        """
        merged_orphan_rows = None
        dropped_duplicate_rows = 0
        merge_reason = None
        # The destination name is occupied in Scribe. Only take it over
        # if that row is a PROVABLY DEAD orphan; never clobber a row that
        # may still belong to a live entity (id "musical chairs" / event
        # backlog), which would corrupt that entity's data.
        occ = await conn.fetchrow(
            "SELECT id, unique_id, domain, platform FROM entities WHERE entity_id = $1",
            new_entity_id,
        )
        src = await conn.fetchrow(
            "SELECT id, unique_id FROM entities WHERE entity_id = $1",
            old_entity_id,
        )
        if occ is None:
            # Freed between the failed UPDATE and now — just rename.
            await conn.execute(
                _RENAME_ENTITY_SQL,
                new_entity_id,
                old_entity_id,
            )
        elif src is None:
            # The UniqueViolation proved this row existed moments
            # ago; only a concurrent delete can land here.
            _LOGGER.warning(
                "[writer.rename_entity] Source %s vanished during "
                "rename to %s; nothing to do.",
                old_entity_id,
                new_entity_id,
            )
            return None  # refused: nothing was modified
        else:
            verdict, occupant_live_eid = self._classify_rename_collision(occ, src)
            if verdict is None:
                # Occupant is a *different* live entity, or cannot be proven
                # dead: refuse. Nothing is modified (safe no-op), but the user
                # must hear about it — their history is now split across two ids.
                _LOGGER.error(
                    "[writer.rename_entity] Refusing %s -> %s: destination is "
                    "not a provably-dead orphan (live_entity=%s, unique_id=%s, "
                    "domain=%s, platform=%s). "
                    "Left unchanged to avoid corrupting a live entity.",
                    old_entity_id,
                    new_entity_id,
                    occupant_live_eid,
                    occ["unique_id"],
                    occ["domain"],
                    occ["platform"],
                )
                if occupant_live_eid is not None:
                    self._report_rename_issue(
                        new_entity_id,
                        "rename_refused_live",
                        {
                            "old_entity_id": old_entity_id,
                            "new_entity_id": new_entity_id,
                            "occupant": occupant_live_eid,
                        },
                    )
                else:
                    self._report_rename_issue(
                        new_entity_id,
                        "rename_refused_unprovable",
                        {
                            "old_entity_id": old_entity_id,
                            "new_entity_id": new_entity_id,
                        },
                    )
                return None  # refused: nothing was modified

            merge_reason = verdict
            # Fold the occupant's history into the renamed entity's
            # metadata_id, drop its row, then rename — one
            # continuous history under the new name.
            merged_orphan_rows, dropped_duplicate_rows = await self._fold_history(
                conn, src["id"], occ["id"]
            )
            await conn.execute(
                "DELETE FROM entities WHERE id = $1",
                occ["id"],
            )
            await conn.execute(
                _RENAME_ENTITY_SQL,
                new_entity_id,
                old_entity_id,
            )
        return merge_reason, merged_orphan_rows, dropped_duplicate_rows

    # ------------------------------------------------------------------
    # Rollups
    # ------------------------------------------------------------------

    async def _init_rollups(self):
        """Keep the hourly and daily summaries of `states_raw` in step.

        A year of a chatty sensor is millions of rows, and a chart of it reads
        every one of them. These are TimescaleDB continuous aggregates: the
        database maintains them itself, incrementally, from what was just
        written, so a query over years touches thousands of rows instead.

        Scribe owns them the way it owns its retention policy: turning the
        option off removes them. They are derived data — dropping them loses
        nothing, and turning it back on rebuilds them from the history.
        """
        if not self.record_states:
            return

        if not self.enable_rollups:
            await self._drop_rollups()
            self._clear_issue(ISSUE_ROLLUPS_FAILED)
            return

        if not self._has_timescaledb:
            # `no_timescaledb` already tells that story; a second card about
            # one feature of the extension would be the same news twice.
            _LOGGER.debug(
                "[writer._init_rollups] No TimescaleDB: no continuous aggregates."
            )
            return

        try:
            for rollup in _ROLLUPS:
                await self._create_rollup(rollup)
            self._clear_issue(ISSUE_ROLLUPS_FAILED)
            _LOGGER.info(
                "[writer._init_rollups] Summaries in place: %s",
                ", ".join(rollup.view for rollup in _ROLLUPS),
            )
        except Exception as e:
            if _is_lock_timeout(e):
                # Only summaries that exist can be in use: they keep working,
                # and the next start brings them up to date.
                _LOGGER.warning(
                    "[writer._init_rollups] The summaries are in use by another "
                    "session; they are left as they are until the next start."
                )
                self._clear_issue(ISSUE_ROLLUPS_FAILED)
                return
            _LOGGER.error(
                "[writer._init_rollups] Could not build the summaries: %s (%s)",
                e,
                type(e).__name__,
                exc_info=True,
            )
            # Recording is unaffected — this is a read-side convenience — but
            # someone turned it on and is waiting for views that are not there.
            self._report_issue(
                ISSUE_ROLLUPS_FAILED,
                "rollups_failed",
                {"error": f"{e} ({type(e).__name__})"},
                severity=ir.IssueSeverity.WARNING,
            )

    async def _create_rollup(self, rollup: "_Rollup"):
        """One continuous aggregate, its refresh policy, and the view over it.

        Every interval here is Scribe's own constant, never user input, so
        they can be written into the statement. `CREATE MATERIALIZED VIEW …
        WITH (timescaledb.continuous)` also refuses to run inside a
        transaction block, which is why each statement goes on its own.
        """
        async with self._pool.acquire() as conn:
            await conn.execute(f"""
                CREATE MATERIALIZED VIEW IF NOT EXISTS {rollup.aggregate}
                WITH (timescaledb.continuous) AS
                SELECT
                    metadata_id,
                    time_bucket(INTERVAL '{rollup.bucket}', time) AS bucket,
                    avg(value) AS value_avg,
                    min(value) AS value_min,
                    max(value) AS value_max,
                    count(*) AS samples
                FROM states_raw
                GROUP BY metadata_id, 2
                WITH NO DATA
            """)

            # The policy is what fills it as states arrive. `start_offset` is
            # how far back each run looks: far enough to catch a batch that
            # arrived late, not so far that it rereads the history every time.
            await conn.execute(
                "SELECT add_continuous_aggregate_policy($1::regclass, "
                "start_offset => $2::text::interval, "
                "end_offset => $3::text::interval, "
                "schedule_interval => $4::text::interval, "
                "if_not_exists => TRUE)",
                rollup.aggregate,
                rollup.start_offset,
                rollup.bucket,
                rollup.schedule,
            )

            # What people query is entity_id, not metadata_id — the same
            # reason `states` exists over `states_raw`.
            body = f"""
                SELECT e.entity_id, r.bucket, r.value_avg, r.value_min,
                       r.value_max, r.samples
                FROM {rollup.aggregate} r
                JOIN entities e ON e.id = r.metadata_id
            """
            if not await self._view_is_current(conn, rollup.view, body):
                await conn.execute(f"CREATE OR REPLACE VIEW {rollup.view} AS {body}")

    async def _drop_rollups(self):
        """Remove the summaries, if this database has any.

        Only ever reached with the option off. The view goes first, since it
        depends on the aggregate, and dropping the aggregate takes its refresh
        policy with it.
        """
        try:
            for rollup in _ROLLUPS:
                if not await self._fetchval(
                    "SELECT to_regclass($1) IS NOT NULL",
                    self._qualified(rollup.aggregate),
                ):
                    continue
                _LOGGER.info(
                    "[writer._drop_rollups] Removing %s: summaries are turned off",
                    rollup.view,
                )
                await self._execute(
                    f"DROP VIEW IF EXISTS {self._qualified(rollup.view)}"
                )
                await self._execute(
                    "DROP MATERIALIZED VIEW IF EXISTS "
                    f"{self._qualified(rollup.aggregate)}"
                )
        except Exception as e:
            _LOGGER.debug(
                "[writer._drop_rollups] Could not remove the summaries: %s (%s)",
                e,
                type(e).__name__,
            )

    # ------------------------------------------------------------------
    # Purge
    # ------------------------------------------------------------------

    async def purge(
        self,
        entity_ids: list[str] | None = None,
        keep_days: int | None = None,
        include_events: bool = False,
    ) -> dict[str, int]:
        """Delete history, and report how much of it went.

        Three shapes, and nothing else deletes anything:

        - entities, with no age: their whole history and their `entities` row,
          so the entity leaves the database entirely. Recording it again
          recreates the row, with a new id and no past.
        - entities, with an age: those entities, older than that.
        - an age alone: everything older than that, events too when asked.

        Deleting inside a compressed chunk is TimescaleDB's business and it
        handles it; the rows go, the chunk stays compressed.
        """
        if not self._pool:
            raise RuntimeError("Database not connected")
        if not entity_ids and keep_days is None:
            raise ValueError("purge needs entity_id, keep_days, or both")

        cutoff = (
            None
            if keep_days is None
            else dt_datetime.now(tz=UTC) - timedelta(days=keep_days)
        )
        purged = {"states": 0, "events": 0, "entities": 0}

        # Held for the same reason a rename holds it: a flush resolving
        # entity_ids must not meet a half-deleted `entities`.
        async with self._metadata_lock:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    if entity_ids:
                        rows = await conn.fetch(
                            "SELECT id, entity_id FROM entities WHERE entity_id = ANY($1)",
                            entity_ids,
                        )
                        ids = [row["id"] for row in rows]
                        if not ids:
                            _LOGGER.warning(
                                "[writer.purge] None of %s is recorded; nothing to purge",
                                entity_ids,
                            )
                            return purged

                        if cutoff is None:
                            purged["states"] = _affected_rows(
                                await conn.execute(
                                    "DELETE FROM states_raw WHERE metadata_id = ANY($1)",
                                    ids,
                                )
                            )
                            purged["entities"] = _affected_rows(
                                await conn.execute(
                                    "DELETE FROM entities WHERE id = ANY($1)", ids
                                )
                            )
                        else:
                            purged["states"] = _affected_rows(
                                await conn.execute(
                                    "DELETE FROM states_raw "
                                    "WHERE metadata_id = ANY($1) AND time < $2",
                                    ids,
                                    cutoff,
                                )
                            )

                        for row in rows:
                            # Whatever was deleted, the cache must not keep
                            # pointing at an id that may no longer exist.
                            metadata_id = self._entity_id_map.pop(
                                row["entity_id"], None
                            )
                            if metadata_id is not None:
                                self._metadata_id_map.pop(metadata_id, None)
                    else:
                        purged["states"] = _affected_rows(
                            await conn.execute(
                                "DELETE FROM states_raw WHERE time < $1", cutoff
                            )
                        )

                    if include_events and cutoff is not None:
                        purged["events"] = _affected_rows(
                            await conn.execute(
                                f"DELETE FROM {self.table_name_events} WHERE time < $1",
                                cutoff,
                            )
                        )

        _LOGGER.warning(
            "[writer.purge] Deleted %d state(s), %d event(s) and %d entity row(s) "
            "(entities=%s, keep_days=%s)",
            purged["states"],
            purged["events"],
            purged["entities"],
            entity_ids or "all",
            keep_days,
        )
        return purged

    async def _fold_history(self, conn, keep_id: int, drop_id: int):
        """Move every state of ``drop_id`` onto ``keep_id``; return (moved, dropped).

        Runs inside the caller's transaction, so the fold is whole or not at
        all. Only the ``states_raw`` rows move: deleting the ``entities`` row
        is left to the caller.

        states_raw's primary key is (metadata_id, time), so any row of
        ``drop_id`` at a timestamp ``keep_id`` already holds would violate it
        and abort the whole transaction. Both rows describe the same instant
        of what is now one entity: the kept row wins and the duplicate is
        deleted first. The timestamps they share are read into an array before
        the DELETE, not matched by a subquery inside it: on compressed chunks
        TimescaleDB can find nothing to delete that way (seen from 2.17 to
        2.32, depending on the plan). Up to 2.27 the UPDATE then stored both
        rows in spite of the key; since 2.28 it fails on it.

        TimescaleDB's ceiling on the rows one transaction may decompress is
        lifted for this transaction only (``is_local``): the fold is meant to
        rewrite the whole history, and stopping it at 100 000 rows only rolls
        it back (#113). Versions without the setting have no such ceiling.
        """
        if (
            await conn.fetchval(
                "SELECT current_setting($1, true)", _DECOMPRESSION_LIMIT_GUC
            )
            is not None
        ):
            await conn.execute(
                "SELECT set_config($1, '0', true)", _DECOMPRESSION_LIMIT_GUC
            )
        dropped = await conn.execute(
            """
            DELETE FROM states_raw
            WHERE metadata_id = $2
              AND time = ANY(ARRAY(
                  SELECT o.time
                  FROM states_raw o
                  JOIN states_raw l ON l.time = o.time
                  WHERE o.metadata_id = $2 AND l.metadata_id = $1
              ))
            """,
            keep_id,
            drop_id,
        )
        moved = await conn.execute(
            "UPDATE states_raw SET metadata_id = $1 WHERE metadata_id = $2",
            keep_id,
            drop_id,
        )
        return _affected_rows(moved), _affected_rows(dropped)

    def _pending_merge(self, new_entity_id: str) -> str | None:
        """The former name whose history ``new_entity_id`` still owes a merge.

        A rename that failed, or a merge that failed after it, is recorded in
        its repair issue, which Home Assistant keeps across restarts: that
        issue *is* the list of merges still to do. A rename Scribe refused is
        not one of them — the occupant may be another live entity.
        """
        issue = ir.async_get(self.hass).async_get_issue(
            DOMAIN, f"rename_collision_{new_entity_id}"
        )
        if issue is None or issue.translation_key not in _PENDING_MERGE_ISSUES:
            return None
        return (issue.translation_placeholders or {}).get("old_entity_id")

    async def merge_split_history(self, entity_id: str) -> None:
        """Finish the merge a failed rename of ``entity_id`` left undone (#113).

        A rename that fails leaves the entity's history under two ``entities``
        rows: the row of its former name, and the row of its new name, which
        the registry sync then fills in with the entity's own coordinates.
        Only that pair is merged, and only while its repair issue says the
        merge is owed — history Scribe did not split itself is left alone.

        The former row is folded only if it carries the same (unique_id,
        platform, domain) as the live entity, which is how Home Assistant
        identifies an entity, and if no live entity goes by its name.

        If the fold fails, the issue stays, saying the history is still split;
        Scribe tries again after the next rename of the entity and at every
        start, and retires the issue once the history is one.
        """
        if not self._pool:
            return
        former = self._pending_merge(entity_id)
        if former is None:
            return
        registry = er.async_get(self.hass)
        entry = registry.async_get(entity_id)
        if entry is None or not entry.unique_id or registry.async_get(former):
            return

        await self._metadata_lock.acquire()
        try:
            async with self._pool.acquire() as conn:
                rows = {
                    r["entity_id"]: r
                    for r in await conn.fetch(
                        "SELECT id, entity_id, unique_id, platform, domain "
                        "FROM entities WHERE entity_id = ANY($1)",
                        [entity_id, former],
                    )
                }
                keep, other = rows.get(entity_id), rows.get(former)
                if other is None:
                    # Nothing left under the former name: the history is one.
                    self._clear_rename_issue(entity_id)
                    return
                if keep is None or any(
                    row[k] != getattr(entry, k)
                    for row in (keep, other)
                    for k in ("unique_id", "platform", "domain")
                ):
                    # The registry sync has not given both rows the entity's
                    # coordinates yet; the next attempt will see them.
                    return
                try:
                    async with conn.transaction():
                        moved, dropped = await self._fold_history(
                            conn, keep["id"], other["id"]
                        )
                        await conn.execute(
                            "DELETE FROM entities WHERE id = $1", other["id"]
                        )
                except Exception as e:
                    _LOGGER.error(
                        "[writer.merge_split_history] History of %s is still "
                        "split with %s: %s (%s)",
                        entity_id,
                        former,
                        e,
                        type(e).__name__,
                        exc_info=True,
                    )
                    self._report_rename_issue(
                        entity_id,
                        "history_split",
                        {
                            "old_entity_id": former,
                            "new_entity_id": entity_id,
                            "error": f"{e} ({type(e).__name__})",
                        },
                    )
                    return

            mid = self._entity_id_map.pop(former, None)
            if mid is not None:
                self._metadata_id_map.pop(mid, None)
            self._clear_rename_issue(entity_id)
            _LOGGER.warning(
                "[writer.merge_split_history] History of %s was split with %s; "
                "merged %s rows into it%s.",
                entity_id,
                former,
                moved,
                f" ({dropped} duplicate rows at timestamps it already had were dropped)"
                if dropped and dropped > 0
                else "",
            )
        finally:
            self._metadata_lock.release()

    async def retry_pending_merges(self) -> None:
        """Run :meth:`merge_split_history` for every merge still owed.

        Called at startup, after the registry sync: the issues Home Assistant
        kept across the restart say which entities those are.
        """
        if not self._pool:
            return
        prefix = "rename_collision_"
        pending = [
            issue_id[len(prefix) :]
            for (domain, issue_id), issue in ir.async_get(self.hass).issues.items()
            if domain == DOMAIN
            and issue_id.startswith(prefix)
            and issue.translation_key in _PENDING_MERGE_ISSUES
        ]
        for entity_id in pending:
            await self.merge_split_history(entity_id)

    def _follow_rename_in_queue(self, old_entity_id: str, new_entity_id: str):
        """Point the states still queued under ``old_entity_id`` at the new name.

        They were recorded before the rename, so they belong to the renamed
        entity. Left as they are, the next flush would resolve them by a name
        that no longer exists and create a fresh, registry-less ``entities``
        row for them: readings missing from the renamed entity's history.
        Must run under ``_metadata_lock``, after a rename that succeeded.
        """
        moved = 0
        for item in self._queue:
            if item.get("type") == "state" and item.get("entity_id") == old_entity_id:
                item["entity_id"] = new_entity_id
                moved += 1
        if moved:
            _LOGGER.debug(
                "[writer.rename_entity] %d queued states of %s now follow %s",
                moved,
                old_entity_id,
                new_entity_id,
            )

    async def rename_entity(self, old_entity_id: str, new_entity_id: str):
        """Rename an entity in the database (metadata only).

        ``states_raw`` references entities through the surrogate ``metadata_id``
        (a foreign key to ``entities.id``), so a rename is a single cheap UPDATE on
        the small ``entities`` table — no history rows are moved or rewritten, and we
        never touch the compressed ``states_raw`` hypertable.

        Collision handling: the target ``new_entity_id`` may already exist in
        ``entities``. That row is **not** automatically assumed to be dead — with
        entity_id "musical chairs" (A → clim while B leaves clim) or a Scribe event
        backlog, it can still belong to a *live* entity, and clobbering it would
        corrupt/misroute that entity's data. So we only take the name over when the
        occupant is a *provably dead orphan*: its registry coordinates
        (``unique_id``, ``domain``, ``platform``) are all known and resolve to
        nothing in Home Assistant's live entity registry. In that case the orphan is
        *reused*: its ``states_raw`` rows are folded into the renamed entity's
        ``metadata_id`` and its ``entities`` row is deleted, so the renamed entity
        carries one continuous history under the new name (typical case: the same
        physical device re-added with a new ``unique_id``). This is the one path
        that rewrites ``states_raw`` rows — proportional to the orphan's history
        size, inside the rename transaction.
        If the occupant is still live — or we cannot prove it is dead (missing
        ``unique_id``/``domain``/``platform``) — we refuse and leave everything
        untouched (safe no-op).
        """
        if not self._pool:
            return

        _LOGGER.info(
            "[writer.rename_entity] Renaming entity %s -> %s",
            old_entity_id,
            new_entity_id,
        )

        merged_orphan_rows = None
        dropped_duplicate_rows = 0
        merge_reason = None
        # Serialized with write_entities and the flush metadata section — see
        # _metadata_lock. Held through cache invalidation so no flush can
        # resolve entity_ids against a half-renamed state.
        await self._metadata_lock.acquire()
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    try:
                        # Fast path — target name is free. Wrapped in a SAVEPOINT so a
                        # unique-violation does not abort the surrounding transaction
                        # (Postgres marks a tx as failed after any error).
                        async with conn.transaction():
                            await conn.execute(
                                _RENAME_ENTITY_SQL,
                                new_entity_id,
                                old_entity_id,
                            )
                    except asyncpg.UniqueViolationError:
                        outcome = await self._take_over_occupied_name(
                            conn, old_entity_id, new_entity_id
                        )
                        if outcome is None:
                            return
                        (
                            merge_reason,
                            merged_orphan_rows,
                            dropped_duplicate_rows,
                        ) = outcome

            # Invalidate the touched cache entries; they are re-resolved lazily from
            # the DB on the next write (rename is rare, so the extra lookup is free).
            for eid in (old_entity_id, new_entity_id):
                mid = self._entity_id_map.pop(eid, None)
                if mid is not None:
                    self._metadata_id_map.pop(mid, None)

            # States recorded under the old name before the rename are still
            # this entity's: they follow it. Flushes drain the queue under the
            # same lock, so every such state is either written already or
            # still queued here.
            self._follow_rename_in_queue(old_entity_id, new_entity_id)

            # A rename to this name succeeded — retire any repair issue a previous
            # refused attempt on the same destination raised. Not one that
            # records a merge still owed: the rename moved a name, the history
            # under the former name is still apart, and only the merge itself
            # may say it is done (#113).
            if self._pending_merge(new_entity_id) is None:
                self._clear_rename_issue(new_entity_id)

            if merged_orphan_rows is not None:
                _LOGGER.warning(
                    "[writer.rename_entity] Renamed entity %s -> %s: destination was a "
                    "%s; reused it by merging %s history rows into the "
                    "renamed entity and deleting the occupant metadata row%s.",
                    old_entity_id,
                    new_entity_id,
                    merge_reason,
                    "an unknown number of"
                    if merged_orphan_rows < 0
                    else merged_orphan_rows,
                    f" ({dropped_duplicate_rows} duplicate rows at timestamps the "
                    "renamed entity already had were dropped)"
                    if dropped_duplicate_rows
                    else "",
                )
            else:
                _LOGGER.info(
                    "[writer.rename_entity] Renamed entity %s -> %s successfully",
                    old_entity_id,
                    new_entity_id,
                )

        except Exception as e:
            _LOGGER.error(
                "[writer.rename_entity] Failed to rename entity %s -> %s: %s (%s)",
                old_entity_id,
                new_entity_id,
                e,
                type(e).__name__,
                exc_info=True,
            )
            # The registry event will not fire again: without this issue the
            # rename is silently lost and the entity's history splits.
            self._report_rename_issue(
                new_entity_id,
                "rename_failed",
                {
                    "old_entity_id": old_entity_id,
                    "new_entity_id": new_entity_id,
                    "error": f"{e} ({type(e).__name__})",
                },
                severity=ir.IssueSeverity.ERROR,
            )
        finally:
            self._metadata_lock.release()

    def _note_flush_failure(self, error: str):
        """Count a failed flush and raise an issue once it stops looking transient.

        A single failure is a blip — a database restart, a brief network drop —
        and the next flush heals it. Repeated ones mean recording has stopped,
        which otherwise shows up nowhere but the log.
        """
        self._consecutive_flush_failures += 1
        if self._consecutive_flush_failures == WRITE_FAILURE_ISSUE_THRESHOLD:
            self._report_issue(
                ISSUE_WRITE_FAILING,
                "write_failing",
                {
                    "failures": str(self._consecutive_flush_failures),
                    "error": error,
                },
                severity=ir.IssueSeverity.ERROR,
            )

    def _report_issue(
        self,
        issue_id: str,
        translation_key: str,
        placeholders: dict[str, str] | None = None,
        severity: "ir.IssueSeverity" = ir.IssueSeverity.WARNING,
        persistent: bool = False,
    ):
        """Surface a condition in the Repairs dashboard (best effort).

        Issues are keyed by `issue_id`, so a repeating condition updates one
        entry instead of piling up, and whoever resolves it calls
        `_clear_issue` with the same id. Never let UI plumbing break a write.
        """
        try:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                issue_id,
                is_fixable=False,
                is_persistent=persistent,
                severity=severity,
                translation_key=translation_key,
                translation_placeholders=placeholders or {},
                learn_more_url=ISSUE_LEARN_MORE_URL,
            )
        except Exception as e:  # never let UI plumbing break the writer
            _LOGGER.debug(
                "[writer._report_issue] Could not create repair issue %s: %s (%s)",
                issue_id,
                e,
                type(e).__name__,
            )

    def _clear_issue(self, issue_id: str):
        """Retire an issue once its condition no longer holds (best effort)."""
        try:
            ir.async_delete_issue(self.hass, DOMAIN, issue_id)
        except Exception as e:
            _LOGGER.debug(
                "[writer._clear_issue] Could not delete repair issue %s: %s (%s)",
                issue_id,
                e,
                type(e).__name__,
            )

    def _report_rename_issue(
        self,
        new_entity_id: str,
        translation_key: str,
        placeholders: dict[str, str],
        severity: "ir.IssueSeverity" = ir.IssueSeverity.WARNING,
    ):
        """Report a rename problem, keyed by the destination entity_id.

        Repeated attempts on the same name update one issue, and any later
        successful rename to that name retires it. The issues that record a
        merge still owed outlive a restart, so the merge is retried at startup.
        """
        self._report_issue(
            f"rename_collision_{new_entity_id}",
            translation_key,
            placeholders,
            severity,
            persistent=translation_key in _PENDING_MERGE_ISSUES,
        )

    def _clear_rename_issue(self, new_entity_id: str):
        """Delete the repair issue for this destination, if one exists."""
        self._clear_issue(f"rename_collision_{new_entity_id}")

    # ------------------------------------------------------------------
    # Query / stats
    # ------------------------------------------------------------------

    async def query(self, sql: str):
        """Execute a read-only query against the database."""
        if not self._pool:
            raise RuntimeError("Database not connected")

        _LOGGER.debug("[writer.query] Executing query (Read-Only): %s", sql)
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute("SET LOCAL TRANSACTION READ ONLY")
                    # Bound the query. This service takes arbitrary SQL from the
                    # UI or an automation, and an unbounded one pins a pooled
                    # connection while it works the server — a single careless
                    # aggregate over a large hypertable can starve the writer and
                    # drag the whole machine into swap. SET LOCAL is scoped to
                    # this transaction, so nothing else is affected.
                    await conn.execute(
                        f"SET LOCAL statement_timeout = {self.query_timeout * 1000}"
                    )
                    # Streamed, and one row past the ceiling: a query that
                    # returns too much must not be held in memory in full
                    # before being refused.
                    rows = []
                    async for row in conn.cursor(sql):
                        rows.append(row)
                        if len(rows) > self.query_max_rows:
                            raise ValueError(
                                f"the query returns more than {self.query_max_rows} rows; "
                                "narrow it with a WHERE, group it with "
                                "time_bucket(), or add a LIMIT"
                            )
                    # Through the same sanitizer the write path uses: a query
                    # can select any type at all, and the result becomes a
                    # service response Home Assistant has to serialize.
                    return [self._sanitize_obj(dict(row)) for row in rows]
        except Exception as e:
            sqlstate = getattr(e, "sqlstate", None)
            _LOGGER.error(
                "[writer.query] Error executing query (sqlstate=%s, type=%s): %s | SQL=%s",
                sqlstate,
                type(e).__name__,
                e,
                sql,
                exc_info=True,
            )
            raise

    # ------------------------------------------------------------------
    # Statistics (each one is optional and independently reported)
    # ------------------------------------------------------------------

    async def _get_states_chunk_stats(self):
        try:
            row = await self._fetchrow(
                """
                SELECT
                    COUNT(*) AS total_chunks,
                    SUM(CASE WHEN is_compressed THEN 1 ELSE 0 END) AS compressed_chunks,
                    SUM(CASE WHEN NOT is_compressed THEN 1 ELSE 0 END) AS uncompressed_chunks
                FROM timescaledb_information.chunks
                WHERE hypertable_name = 'states_raw' AND hypertable_schema = $1
            """,
                self.active_schema,
            )
            if row:
                return {
                    "states_total_chunks": row["total_chunks"] or 0,
                    "states_compressed_chunks": row["compressed_chunks"] or 0,
                    "states_uncompressed_chunks": row["uncompressed_chunks"] or 0,
                }
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:states_chunk] Failed: %s (%s)",
                e,
                type(e).__name__,
            )
        return {}

    async def _get_states_size_stats(self):
        total_bytes = 0
        compressed_bytes = 0
        before_bytes = 0
        after_bytes = 0

        try:
            total_bytes = (
                await self._fetchval(
                    "SELECT total_bytes FROM hypertable_detailed_size('states_raw')"
                )
                or 0
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:states_total_size] Failed: %s (%s)",
                e,
                type(e).__name__,
            )

        # One call for both figures: `hypertable_compression_stats` aggregates
        # over every chunk, and asking it twice per refresh — once for the
        # compressed size, once for the ratio — doubled that for nothing.
        try:
            row = await self._fetchrow(
                "SELECT before_compression_total_bytes, after_compression_total_bytes "
                "FROM hypertable_compression_stats('states_raw')"
            )
            if row:
                before_bytes = row["before_compression_total_bytes"] or 0
                after_bytes = row["after_compression_total_bytes"] or 0
                compressed_bytes = after_bytes
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:states_compression_stats] Failed: %s (%s)",
                e,
                type(e).__name__,
            )

        return {
            "states_total_size": total_bytes,
            "states_compressed_size": compressed_bytes,
            "states_uncompressed_size": max(0, total_bytes - compressed_bytes),
            "states_before_compression_total_bytes": before_bytes,
            "states_after_compression_total_bytes": after_bytes,
        }

    async def _get_events_chunk_stats(self):
        try:
            row = await self._fetchrow(
                f"""
                SELECT
                    COUNT(*) AS total_chunks,
                    SUM(CASE WHEN is_compressed THEN 1 ELSE 0 END) AS compressed_chunks,
                    SUM(CASE WHEN NOT is_compressed THEN 1 ELSE 0 END) AS uncompressed_chunks
                FROM timescaledb_information.chunks
                WHERE hypertable_name = '{self.table_name_events}'
                  AND hypertable_schema = $1
            """,
                self.active_schema,
            )
            if row:
                return {
                    "events_total_chunks": row["total_chunks"] or 0,
                    "events_compressed_chunks": row["compressed_chunks"] or 0,
                    "events_uncompressed_chunks": row["uncompressed_chunks"] or 0,
                }
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:events_chunk] Failed: %s (%s)",
                e,
                type(e).__name__,
            )
        return {}

    async def _get_events_size_stats(self):
        total_bytes = 0
        compressed_bytes = 0
        before_bytes = 0
        after_bytes = 0

        try:
            total_bytes = (
                await self._fetchval(
                    f"SELECT total_bytes FROM hypertable_detailed_size('{self.table_name_events}')"
                )
                or 0
            )
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:events_total_size] Failed: %s (%s)",
                e,
                type(e).__name__,
            )

        # One call for both figures: `hypertable_compression_stats` aggregates
        # over every chunk, and asking it twice per refresh — once for the
        # compressed size, once for the ratio — doubled that for nothing.
        try:
            row = await self._fetchrow(
                "SELECT before_compression_total_bytes, after_compression_total_bytes "
                f"FROM hypertable_compression_stats('{self.table_name_events}')"
            )
            if row:
                before_bytes = row["before_compression_total_bytes"] or 0
                after_bytes = row["after_compression_total_bytes"] or 0
                compressed_bytes = after_bytes
        except Exception as e:
            _LOGGER.debug(
                "[writer.get_db_stats:events_compression_stats] Failed: %s (%s)",
                e,
                type(e).__name__,
            )

        return {
            "events_total_size": total_bytes,
            "events_compressed_size": compressed_bytes,
            "events_uncompressed_size": max(0, total_bytes - compressed_bytes),
            "events_before_compression_total_bytes": before_bytes,
            "events_after_compression_total_bytes": after_bytes,
        }

    async def get_db_stats(self, stats_type: str = "all"):
        """Fetch database statistics using TimescaleDB chunks view.

        Args:
            stats_type: Type of stats to fetch - "chunk", "size", or "all"
        """
        stats = {}
        if not self._pool:
            return stats

        tasks = []

        if self.record_states:
            if stats_type in ("chunk", "all"):
                tasks.append(self._get_states_chunk_stats())
            if stats_type in ("size", "all"):
                tasks.append(self._get_states_size_stats())

        if self.record_events:
            if stats_type in ("chunk", "all"):
                tasks.append(self._get_events_chunk_stats())
            if stats_type in ("size", "all"):
                tasks.append(self._get_events_size_stats())

        if tasks:
            results = await asyncio.gather(*tasks)
            for result in results:
                stats.update(result)

        return stats

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def running(self):
        return self._running

    @property
    def buffer_size(self):
        return len(self._queue)

    @property
    def states_rate_minute(self):
        """Return states written per minute (rolling window)."""
        return sum(count for _, count in self._states_history)

    @property
    def events_rate_minute(self):
        """Return events written per minute (rolling window)."""
        return sum(count for _, count in self._events_history)
