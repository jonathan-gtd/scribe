"""A database created with the SQL_ASCII encoding (issue #119).

PostgreSQL stores bytes as they come in such a database, but its JSON parser
must translate every \\uXXXX escape to the server encoding, and SQL_ASCII has
nothing above U+007F: `'{"u": "\\u00b0C"}'::jsonb` fails with "Unicode escape
value could not be translated to the server's encoding SQL_ASCII". Python's
`json.dumps` writes exactly that escape by default, so one "°C" in a batch took
the whole batch down — in the writer and in every migration script.

psycopg2 adds a second failure on top: left to follow the server's encoding, it
encodes with the ascii codec and cannot even send "é".
"""

import json
import sqlite3
from datetime import timedelta
from urllib.parse import urlparse, urlunparse

import asyncpg
import psycopg2
import pytest

from .conftest import DSN, dsn_reachable, make_writer, write_states
from .test_migration_scripts import END, START, load_script

ASCII_DB = "scribe_sql_ascii"

ATTRIBUTES = {"unit_of_measurement": "°C", "friendly_name": "Séjour µ-capteur"}


def _ascii_dsn():
    return urlunparse(urlparse(DSN)._replace(path=f"/{ASCII_DB}"))


async def _drop_ascii_db(conn):
    await conn.execute(f'DROP DATABASE IF EXISTS "{ASCII_DB}" WITH (FORCE)')


@pytest.fixture
async def ascii_writer(hass, socket_enabled):
    """A started writer on a fresh SQL_ASCII database: Scribe's schema, no rows."""
    if not await dsn_reachable():
        pytest.skip(f"no TimescaleDB at {DSN}")
    admin = await asyncpg.connect(DSN)
    try:
        await _drop_ascii_db(admin)
        await admin.execute(
            f"CREATE DATABASE \"{ASCII_DB}\" ENCODING 'SQL_ASCII' "
            "LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
        )
    finally:
        await admin.close()

    writer = make_writer(hass, db_url=_ascii_dsn())
    await writer.start()
    assert writer._pool is not None, "writer failed to connect"
    async with writer._pool.acquire() as conn:
        assert await conn.fetchval("SHOW server_encoding") == "SQL_ASCII"
    yield writer
    await writer.stop()

    admin = await asyncpg.connect(DSN)
    try:
        await _drop_ascii_db(admin)
    finally:
        await admin.close()


def _ascii_conn():
    return psycopg2.connect(_ascii_dsn(), client_encoding="UTF8")


def _ascii_rows():
    with _ascii_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT e.entity_id, s.attributes "
            "FROM states_raw s JOIN entities e ON e.id = s.metadata_id "
            "ORDER BY s.time"
        )
        return cur.fetchall()


@pytest.fixture
def ascii_migration_env(monkeypatch, tmp_path):
    """Point a migration script at the SQL_ASCII database, as source and destination."""
    parsed = urlparse(DSN)
    monkeypatch.chdir(tmp_path)
    for prefix in ("SCRIBE", "LTSS"):
        monkeypatch.setenv(f"{prefix}_HOST", parsed.hostname)
        monkeypatch.setenv(f"{prefix}_PORT", str(parsed.port))
        monkeypatch.setenv(f"{prefix}_DB", ASCII_DB)
        monkeypatch.setenv(f"{prefix}_USER", parsed.username)
        monkeypatch.setenv(f"{prefix}_PASS", parsed.password)
    monkeypatch.setenv("MIGRATION_START_TIME", START.isoformat())
    monkeypatch.setenv("MIGRATION_END_TIME", END.isoformat())
    monkeypatch.setenv("CHUNK_SIZE", "4")
    monkeypatch.setenv("PURGE_DESTINATION", "False")


@pytest.mark.asyncio
async def test_writer_stores_non_ascii_attributes(ascii_writer):
    """The writer's jsonb codec: one "°C" used to fail every flush, forever."""
    await write_states(
        ascii_writer, "sensor.sejour", 1, value=21.5, attributes=ATTRIBUTES
    )

    assert not ascii_writer._queue, "the batch went back to the queue: the flush failed"
    async with ascii_writer._pool.acquire() as conn:
        attributes = await conn.fetchval(
            "SELECT attributes FROM states WHERE entity_id = 'sensor.sejour'"
        )
    assert attributes == ATTRIBUTES


@pytest.mark.asyncio
async def test_ltss_migrates_into_a_sql_ascii_database(
    ascii_writer, ascii_migration_env
):
    """The report: LTSS rows with "°C" in their attributes, every chunk refused."""
    with _ascii_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE ltss (time TIMESTAMPTZ, entity_id TEXT, "
            "state TEXT, attributes JSONB)"
        )
        cur.execute(
            "INSERT INTO ltss VALUES (%s, %s, %s, %s)",
            (
                START + timedelta(hours=1),
                "sensor.sejour",
                "21.5",
                json.dumps(ATTRIBUTES, ensure_ascii=False),
            ),
        )
        conn.commit()

    load_script("ltss2scribe").migrate()

    assert _ascii_rows() == [("sensor.sejour", ATTRIBUTES)]


@pytest.mark.asyncio
async def test_recorder_migrates_escaped_attributes_into_a_sql_ascii_database(
    ascii_writer, ascii_migration_env, monkeypatch, tmp_path
):
    """Recorder attribute text holding \\u00b0, as older Home Assistant wrote it."""
    recorder = tmp_path / "home-assistant_v2.db"
    conn = sqlite3.connect(recorder)
    conn.executescript(
        """
        CREATE TABLE schema_changes (change_id INTEGER PRIMARY KEY, schema_version INTEGER);
        CREATE TABLE states_meta (metadata_id INTEGER PRIMARY KEY, entity_id TEXT);
        CREATE TABLE state_attributes (attributes_id INTEGER PRIMARY KEY, shared_attrs TEXT);
        CREATE TABLE states (
            state_id INTEGER PRIMARY KEY, metadata_id INTEGER, state TEXT,
            last_updated_ts REAL, attributes_id INTEGER
        );
        INSERT INTO schema_changes VALUES (1, 53);
        INSERT INTO states_meta VALUES (1, 'sensor.sejour');
        INSERT INTO states_meta VALUES (2, 'sensor.salle');
        """
    )
    escaped = json.dumps(ATTRIBUTES)
    assert "\\u00b0" in escaped
    conn.execute("INSERT INTO state_attributes VALUES (1, ?)", (escaped,))
    conn.execute(
        "INSERT INTO state_attributes VALUES (2, ?)",
        (json.dumps(ATTRIBUTES, ensure_ascii=False),),
    )
    for index in (1, 2):
        conn.execute(
            "INSERT INTO states VALUES (?, ?, '21.5', ?, ?)",
            (index, index, (START + timedelta(hours=index)).timestamp(), index),
        )
    conn.commit()
    conn.close()
    monkeypatch.setenv("RECORDER_TYPE", "sqlite")
    monkeypatch.setenv("RECORDER_DB_PATH", str(recorder))

    load_script("recorder2scribe").migrate()

    assert _ascii_rows() == [
        ("sensor.sejour", ATTRIBUTES),
        ("sensor.salle", ATTRIBUTES),
    ]
