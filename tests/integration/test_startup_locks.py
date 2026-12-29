"""Startup against a database that another session is reading (#122).

Every start checks the schema, and some of those checks take an exclusive lock
when they run. Behind a long reader — a backup scanning states_raw for an hour —
one used to wait as long as the reader ran, past Home Assistant's bootstrap
timeout, which cancelled the entry until the next restart. These tests hold a
reader open while Scribe starts, and pin down that the start neither waits for
it nor reports a failure for what it could not do in that time.
"""

import asyncio
import time

import asyncpg
import pytest

from homeassistant.helpers import issue_registry as ir

from custom_components.scribe.const import DOMAIN
from custom_components.scribe.writer import (
    ISSUE_NO_COMPRESSION,
    ISSUE_ROLLUPS_FAILED,
    ISSUE_SCHEMA_FAILED,
    ISSUE_VIEW_FAILED,
)

from .conftest import DSN, make_writer, write_states

# Far below the 10 s bound: a start that waited for a lock at all fails this.
NO_WAIT = 5


async def _prepared_database(hass, **overrides):
    """Build the schema and write a few rows, then stop: a database to restart on."""
    w = make_writer(hass, **overrides)
    await w.start()
    await write_states(w, "sensor.temperature", 5)
    await w.stop()


async def _reader(*relations):
    """A session that read `relations` and keeps its transaction open."""
    conn = await asyncpg.connect(DSN)
    tx = conn.transaction()
    await tx.start()
    for relation in relations:
        await conn.fetch(f"SELECT * FROM {relation} LIMIT 1")
    return conn, tx


async def _release(reader):
    conn, tx = reader
    await tx.rollback()
    await conn.close()


def _issue(hass, issue_id):
    return ir.async_get(hass).async_get_issue(DOMAIN, issue_id)


async def _timed_start(w, limit):
    started = time.monotonic()
    await asyncio.wait_for(w.start(), timeout=limit)
    return time.monotonic() - started


@pytest.mark.asyncio
async def test_a_reader_of_states_raw_does_not_hold_up_startup(hass, clean_db):
    """The case reported: the compression ALTER queued behind a backup."""
    await _prepared_database(hass)
    reader = await _reader("states_raw")
    w = make_writer(hass)
    try:
        await _timed_start(w, NO_WAIT)
        assert w._connected
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
        assert _issue(hass, ISSUE_NO_COMPRESSION.format(table="states_raw")) is None

        # Writing does not need what the reader holds either.
        await write_states(w, "sensor.temperature", 5, start=100)
        assert not w._queue
    finally:
        await w.stop()
        await _release(reader)


@pytest.mark.timescaledb
@pytest.mark.asyncio
async def test_a_reader_of_the_views_does_not_hold_up_startup(hass, clean_db):
    """Views that already read what Scribe would write are not replaced."""
    await _prepared_database(hass, enable_rollups=True)
    reader = await _reader("states", "states_hourly", "states_daily", "states_raw")
    w = make_writer(hass, enable_rollups=True)
    try:
        await _timed_start(w, NO_WAIT)
        assert w._connected
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
        assert _issue(hass, ISSUE_VIEW_FAILED) is None
        assert _issue(hass, ISSUE_ROLLUPS_FAILED) is None
    finally:
        await w.stop()
        await _release(reader)


# The states view as an older release could have left it: same columns, other
# query. CREATE OR REPLACE accepts it, and a start has to bring it up to date.
_OLD_STATES_VIEW = """
    CREATE OR REPLACE VIEW states AS
    SELECT s.time, e.entity_id, s.state, s.value, s.attributes
    FROM states_raw s JOIN entities e ON e.id = s.metadata_id
"""


async def _states_view_is_scribes(conn):
    return "MATERIALIZED" in await conn.fetchval("SELECT pg_get_viewdef('states')")


@pytest.mark.asyncio
async def test_a_changed_view_in_use_is_kept_then_replaced(hass, clean_db):
    """A view that must change but is in use: bounded wait, kept, replaced later."""
    await _prepared_database(hass)
    conn = await asyncpg.connect(DSN)
    try:
        await conn.execute(_OLD_STATES_VIEW)
    finally:
        await conn.close()

    reader = await _reader("states", "states_raw")
    w = make_writer(hass)
    w.startup_lock_timeout = "1s"
    try:
        await _timed_start(w, NO_WAIT)
        assert w._connected
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
        assert _issue(hass, ISSUE_VIEW_FAILED) is None
    finally:
        await w.stop()
        await _release(reader)

    conn = await asyncpg.connect(DSN)
    try:
        assert not await _states_view_is_scribes(conn)
        assert await conn.fetchval("SELECT count(*) FROM states") == 5
    finally:
        await conn.close()

    # Nobody in the way: the next start replaces it.
    w = make_writer(hass)
    try:
        await w.start()
    finally:
        await w.stop()
    conn = await asyncpg.connect(DSN)
    try:
        assert await _states_view_is_scribes(conn)
    finally:
        await conn.close()


@pytest.mark.timescaledb
@pytest.mark.asyncio
async def test_an_alter_that_must_run_waits_no_longer_than_the_bound(hass, clean_db):
    """Compression off and a reader in the way: give up, then catch up later."""
    await _prepared_database(hass)
    conn = await asyncpg.connect(DSN)
    try:
        await conn.execute("SELECT remove_compression_policy('states_raw')")
        await conn.execute("ALTER TABLE states_raw SET (timescaledb.compress = false)")
    finally:
        await conn.close()

    reader = await _reader("states_raw")
    w = make_writer(hass)
    w.startup_lock_timeout = "1s"
    try:
        await _timed_start(w, NO_WAIT)
        assert w._connected
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
        assert not await w._compression_configured("states_raw", "metadata_id")
    finally:
        await w.stop()
        await _release(reader)

    # The next start, with nobody in the way, sets compression up.
    w = make_writer(hass)
    try:
        await w.start()
        assert await w._compression_configured("states_raw", "metadata_id")
        assert _issue(hass, ISSUE_NO_COMPRESSION.format(table="states_raw")) is None
    finally:
        await w.stop()


@pytest.mark.asyncio
async def test_the_bound_stays_with_the_schema_build(hass, clean_db):
    """Writes and queries that share the pool keep waiting as long as they must."""
    w = make_writer(hass)
    try:
        await w.start()
        async with w._pool.acquire() as conn:
            assert await conn.fetchval("SHOW lock_timeout") == "0"
    finally:
        await w.stop()


@pytest.mark.timescaledb
@pytest.mark.asyncio
@pytest.mark.parametrize("columnstore_view", [True, False])
async def test_compression_settings_are_read_from_either_view(
    hass, clean_db, monkeypatch, columnstore_view
):
    """TimescaleDB renamed the view and will remove the old one.

    Reading neither would run the compression ALTER, and its exclusive lock, at
    every start again. Without the new view (before 2.18) the old one is read.
    """
    if not columnstore_view:
        monkeypatch.setattr(
            "custom_components.scribe.writer._COLUMNSTORE_SETTINGS_SQL",
            "SELECT $1::text, $2::text, $3::text FROM no_such_view",
        )
    w = make_writer(hass)
    try:
        await w.start()
        assert await w._compression_configured("states_raw", "metadata_id")
        assert not await w._compression_configured("states_raw", "state")
        assert await w._compression_configured("events", "event_type")
    finally:
        await w.stop()
