"""The context of each state change, recorded in states_raw (`record_state_context`).

`events` keeps the Home Assistant context of every event but skips
`state_changed`, so a state in Scribe could not be traced to what caused it.
With the option on, states_raw gets `context_id`, `context_user_id` and
`context_parent_id`, named and typed as in `events`, and they join.

These run against a real TimescaleDB and a real Home Assistant: the contexts
are the ones a service call, an automation and an external change really
produce, and the columns are added to a table that already has history —
compressed chunks included.
"""

import asyncio
import time

import asyncpg
import pytest

from homeassistant.core import Context
from homeassistant.helpers import issue_registry as ir
from homeassistant.setup import async_setup_component

from custom_components.scribe.const import CONF_RECORD_STATE_CONTEXT, DOMAIN
from custom_components.scribe.writer import (
    ISSUE_SCHEMA_FAILED,
    ISSUE_VIEW_FAILED,
    STATE_CONTEXT_COLUMNS,
)

from .conftest import DSN, make_writer, write_states

# Far below the 10 s bound on startup locks: a start that waited on one fails.
NO_WAIT = 5

_CONTEXT = {
    "context_id": "01JCONTEXT0000000000000000",
    "context_user_id": "a1b2c3d4e5f60718293a4b5c6d7e8f90",
    "context_parent_id": "01JPARENT00000000000000000",
}


async def _states_raw_columns(conn) -> list[str]:
    rows = await conn.fetch(
        "SELECT attname FROM pg_attribute "
        "WHERE attrelid = 'states_raw'::regclass AND attnum > 0 "
        "AND NOT attisdropped ORDER BY attnum"
    )
    return [r["attname"] for r in rows]


async def _column_types(conn, table) -> dict[str, str]:
    rows = await conn.fetch(
        "SELECT column_name, data_type, is_nullable "
        "FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = $1 "
        "AND column_name = ANY($2::text[])",
        table,
        list(STATE_CONTEXT_COLUMNS),
    )
    return {r["column_name"]: (r["data_type"], r["is_nullable"]) for r in rows}


async def _latest(conn, entity_id):
    return await conn.fetchrow(
        "SELECT s.state, s.context_id, s.context_user_id, s.context_parent_id "
        "FROM states_raw s JOIN entities e ON e.id = s.metadata_id "
        "WHERE e.entity_id = $1 ORDER BY s.time DESC LIMIT 1",
        entity_id,
    )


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
async def test_off_leaves_states_raw_as_it_was(hass, clean_db):
    """Nobody who leaves the option alone gets a new column, or a new write."""
    w = make_writer(hass)
    try:
        await w.start()
        # Queued items that do carry a context are written without it.
        await write_states(w, "sensor.temperature", 3, **_CONTEXT)
        assert not w._queue
        async with w._pool.acquire() as conn:
            assert await _states_raw_columns(conn) == [
                "time",
                "metadata_id",
                "state",
                "value",
                "attributes",
            ]
            assert await conn.fetchval("SELECT count(*) FROM states_raw") == 3
    finally:
        await w.stop()


@pytest.mark.asyncio
async def test_on_adds_the_columns_as_events_has_them(hass, clean_db):
    """Same names, same type, nullable: `states_raw.context_id = events.context_id`."""
    w = make_writer(hass, record_state_context=True)
    try:
        await w.start()
        async with w._pool.acquire() as conn:
            assert await _column_types(conn, "states_raw") == await _column_types(
                conn, "events"
            )
            assert await _column_types(conn, "states_raw") == {
                column: ("text", "YES") for column in STATE_CONTEXT_COLUMNS
            }

        await write_states(w, "sensor.temperature", 1, **_CONTEXT)
        async with w._pool.acquire() as conn:
            row = await _latest(conn, "sensor.temperature")
        assert dict(row) == {"state": "s0", **_CONTEXT}
    finally:
        await w.stop()


@pytest.mark.asyncio
async def test_each_change_carries_what_caused_it(hass, scribe_entry):
    """A user's service call, the automation it triggers, a change from outside."""
    _, writer = await scribe_entry(**{CONF_RECORD_STATE_CONTEXT: True})
    assert await async_setup_component(
        hass, "input_boolean", {"input_boolean": {"lamp": None, "fan": None}}
    )
    assert await async_setup_component(
        hass,
        "automation",
        {
            "automation": {
                "id": "fan_follows_lamp",
                "alias": "Fan follows lamp",
                "triggers": [
                    {"trigger": "state", "entity_id": "input_boolean.lamp", "to": "on"}
                ],
                "actions": [
                    {
                        "action": "input_boolean.turn_on",
                        "target": {"entity_id": "input_boolean.fan"},
                    }
                ],
            }
        },
    )
    await hass.async_block_till_done()

    # A user turns the lamp on; the automation turns the fan on.
    user = await hass.auth.async_create_user("Alice")
    by_user = Context(user_id=user.id)
    await hass.services.async_call(
        "input_boolean",
        "turn_on",
        {"entity_id": "input_boolean.lamp"},
        blocking=True,
        context=by_user,
    )
    await hass.async_block_till_done()
    # The device reports on its own.
    hass.states.async_set("sensor.outside_temperature", "12.5")
    await hass.async_block_till_done()

    by_automation = hass.states.get("input_boolean.fan").context
    from_outside = hass.states.get("sensor.outside_temperature").context
    await writer._flush()

    async with writer._pool.acquire() as conn:
        lamp = await _latest(conn, "input_boolean.lamp")
        fan = await _latest(conn, "input_boolean.fan")
        outside = await _latest(conn, "sensor.outside_temperature")

        # The user's change leads back to the service call that made it...
        called = await conn.fetchval(
            "SELECT ev.event_data->>'service' "
            "FROM states_raw s "
            "JOIN entities e ON e.id = s.metadata_id "
            "JOIN events ev ON ev.context_id = s.context_id "
            "WHERE e.entity_id = 'input_boolean.lamp' "
            "AND ev.event_type = 'call_service'"
        )
        # ...and the automation's run and the change it made share a context,
        # which is the whole point of the columns.
        triggered = await conn.fetchrow(
            "SELECT ev.context_id, ev.context_parent_id "
            "FROM states_raw s "
            "JOIN entities e ON e.id = s.metadata_id "
            "JOIN events ev ON ev.context_id = s.context_id "
            "WHERE e.entity_id = 'input_boolean.fan' "
            "AND ev.event_type = 'automation_triggered'"
        )

    assert dict(lamp) == {
        "state": "on",
        "context_id": by_user.id,
        "context_user_id": user.id,
        "context_parent_id": None,
    }
    assert dict(fan) == {
        "state": "on",
        "context_id": by_automation.id,
        "context_user_id": None,
        "context_parent_id": by_user.id,
    }
    assert by_automation.id != by_user.id
    assert dict(outside) == {
        "state": None,
        "context_id": from_outside.id,
        "context_user_id": None,
        "context_parent_id": None,
    }
    assert called == "turn_on"
    assert triggered is not None
    assert triggered["context_parent_id"] == by_user.id


@pytest.mark.asyncio
async def test_the_startup_snapshot_records_the_same_context(hass, scribe_entry):
    """A state set before Scribe starts keeps the context of the change that set it."""
    user = await hass.auth.async_create_user("Bob")
    by_user = Context(user_id=user.id)
    hass.states.async_set("sensor.set_before_scribe", "3", context=by_user)
    await hass.async_block_till_done()

    _, writer = await scribe_entry(**{CONF_RECORD_STATE_CONTEXT: True})
    await writer._flush()

    async with writer._pool.acquire() as conn:
        row = await _latest(conn, "sensor.set_before_scribe")
    assert dict(row) == {
        "state": None,
        "context_id": by_user.id,
        "context_user_id": user.id,
        "context_parent_id": None,
    }


@pytest.mark.timescaledb
@pytest.mark.asyncio
async def test_turning_it_on_over_compressed_history(hass, clean_db):
    """History written before, compressed or not, stays — with a NULL context."""
    off = make_writer(hass, enable_rollups=True)
    try:
        await off.start()
        await write_states(off, "sensor.temperature", 10)
        async with off._pool.acquire() as conn:
            compressed = await conn.fetchval(
                "SELECT count(compress_chunk(c)) FROM show_chunks('states_raw') c"
            )
        assert compressed >= 1
    finally:
        await off.stop()

    on = make_writer(hass, enable_rollups=True, record_state_context=True)
    try:
        await on.start()
        assert on._state_context_columns
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
        assert _issue(hass, ISSUE_VIEW_FAILED) is None

        # A late state, inside the compressed chunk, and one after it.
        await write_states(on, "sensor.temperature", 1, start=10, **_CONTEXT)
        await write_states(on, "sensor.temperature", 1, start=86400 * 30, **_CONTEXT)

        async with on._pool.acquire() as conn:
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM states_raw WHERE context_id IS NULL"
                )
                == 10
            )
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM states_raw WHERE context_id = $1",
                    _CONTEXT["context_id"],
                )
                == 2
            )
            # The view's inner `SELECT *` was expanded when it was created, so
            # the start that added the columns replaced it, once (#125). It
            # keeps its five columns and reads every row.
            assert "context_id" in await conn.fetchval(
                "SELECT pg_get_viewdef('states')"
            )
            assert await conn.fetchval("SELECT count(*) FROM states") == 12
            assert [
                a.name
                for a in (await conn.prepare("SELECT * FROM states")).get_attributes()
            ] == ["time", "entity_id", "state", "value", "attributes"]
            # The summaries still refresh over the altered table.
            await conn.execute(
                "CALL refresh_continuous_aggregate('states_hourly_raw', NULL, NULL)"
            )
            assert await conn.fetchval("SELECT sum(samples) FROM states_hourly") == 12
    finally:
        await on.stop()


@pytest.mark.asyncio
async def test_a_later_start_alters_and_replaces_nothing(hass, clean_db):
    """Once the columns are there, a start waits on no reader, on or off."""
    w = make_writer(hass, record_state_context=True)
    await w.start()
    await write_states(w, "sensor.temperature", 3, **_CONTEXT)
    await w.stop()

    for enabled in (True, False):
        reader = await _reader("states", "states_raw")
        w = make_writer(hass, record_state_context=enabled)
        w.startup_lock_timeout = "1s"
        try:
            # Under the bound: neither an ALTER nor a view replacement ran.
            assert await _timed_start(w, NO_WAIT) < 1
            assert w._connected
            assert w._state_context_columns is enabled
            assert _issue(hass, ISSUE_VIEW_FAILED) is None
        finally:
            await w.stop()
            await _release(reader)


@pytest.mark.asyncio
async def test_turning_it_off_keeps_the_columns_and_what_they_hold(hass, clean_db):
    """They are recorded data, like a table whose recording is turned off."""
    on = make_writer(hass, record_state_context=True)
    try:
        await on.start()
        await write_states(on, "sensor.temperature", 3, **_CONTEXT)
    finally:
        await on.stop()

    off = make_writer(hass)
    try:
        await off.start()
        assert not off._state_context_columns
        # Written without naming the columns: they are NULL from here on.
        await write_states(off, "sensor.temperature", 2, start=10, **_CONTEXT)
        assert not off._queue
        async with off._pool.acquire() as conn:
            assert set(STATE_CONTEXT_COLUMNS) <= set(await _states_raw_columns(conn))
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM states_raw WHERE context_id = $1",
                    _CONTEXT["context_id"],
                )
                == 3
            )
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM states_raw WHERE context_id IS NULL"
                )
                == 2
            )
            assert await conn.fetchval("SELECT count(*) FROM states") == 5
    finally:
        await off.stop()


@pytest.mark.asyncio
async def test_a_reader_in_the_way_delays_the_columns_not_the_states(hass, clean_db):
    """The ALTER gives up after the bound; states are recorded without context."""
    w = make_writer(hass)
    await w.start()
    await write_states(w, "sensor.temperature", 3)
    await w.stop()

    reader = await _reader("states_raw")
    w = make_writer(hass, record_state_context=True)
    w.startup_lock_timeout = "1s"
    try:
        await _timed_start(w, NO_WAIT)
        assert w._connected
        assert not w._state_context_columns
        assert _issue(hass, ISSUE_SCHEMA_FAILED) is None
    finally:
        await _release(reader)
    try:
        await write_states(w, "sensor.temperature", 2, start=10, **_CONTEXT)
        assert not w._queue
        async with w._pool.acquire() as conn:
            assert await conn.fetchval("SELECT count(*) FROM states_raw") == 5
            assert not set(STATE_CONTEXT_COLUMNS) & set(await _states_raw_columns(conn))
    finally:
        await w.stop()

    # Nobody in the way: the next start adds them.
    w = make_writer(hass, record_state_context=True)
    try:
        await w.start()
        assert w._state_context_columns
        await write_states(w, "sensor.temperature", 1, start=20, **_CONTEXT)
        async with w._pool.acquire() as conn:
            assert dict(await _latest(conn, "sensor.temperature")) == {
                "state": "s0",
                **_CONTEXT,
            }
    finally:
        await w.stop()
