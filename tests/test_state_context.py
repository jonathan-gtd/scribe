"""`record_state_context`: what is queued, and what COPY is asked to write.

What actually lands in states_raw — the columns, a real service call, an
automation, compressed history — is in tests/integration/test_state_context.py.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from homeassistant.const import EVENT_STATE_CHANGED
from homeassistant.core import Context, Event

from custom_components.scribe import (
    _make_state_listener,
    _record_current_states,
    _resolve_settings,
    _state_row,
)
from custom_components.scribe.const import (
    CONF_DB_URL,
    CONF_RECORD_STATE_CONTEXT,
    DOMAIN,
)
from custom_components.scribe.writer import ScribeWriter, WriterConfig

_BASE_COLUMNS = ["time", "metadata_id", "state", "value", "attributes"]
_CONTEXT_COLUMNS = ["context_id", "context_user_id", "context_parent_id"]


def _set_with_context(hass):
    context = Context(user_id="user-1", parent_id="parent-1")
    hass.states.async_set("light.kitchen", "on", {"brightness": 200}, context=context)
    return hass.states.get("light.kitchen"), context


async def test_off_queues_the_row_it_always_did(hass):
    """No new key in a queued state, so nothing downstream changes either."""
    state, _ = _set_with_context(hass)

    assert set(_state_row(state, set())) == {
        "type",
        "time",
        "entity_id",
        "state",
        "value",
        "attributes",
    }


async def test_on_queues_the_context_of_the_change(hass):
    state, context = _set_with_context(hass)

    row = _state_row(state, set(), True)

    assert row["context_id"] == context.id
    assert row["context_user_id"] == "user-1"
    assert row["context_parent_id"] == "parent-1"


async def test_the_snapshot_and_the_listener_queue_the_same_row(hass):
    """The startup snapshot is only deduplicated if it is the listener's row."""
    state, _ = _set_with_context(hass)
    listener_writer, snapshot_writer = MagicMock(), MagicMock()
    snapshot_writer.deduplicates_states = True

    _make_state_listener(listener_writer, lambda _: True, set(), True)(
        Event(
            EVENT_STATE_CHANGED,
            {"entity_id": state.entity_id, "old_state": None, "new_state": state},
        )
    )
    _record_current_states(hass, snapshot_writer, lambda _: True, set(), True)

    from_listener = listener_writer.enqueue.call_args.args[0]
    from_snapshot = snapshot_writer.enqueue.call_args.args[0]
    assert from_snapshot == from_listener
    assert from_snapshot["context_user_id"] == "user-1"


@pytest.mark.parametrize(
    ("yaml", "options", "expected"),
    [
        ({}, {}, False),
        ({}, {CONF_RECORD_STATE_CONTEXT: True}, True),
        ({CONF_RECORD_STATE_CONTEXT: False}, {CONF_RECORD_STATE_CONTEXT: True}, False),
    ],
)
async def test_the_setting_is_resolved_like_the_others(hass, yaml, options, expected):
    """Off by default; YAML first, then the options flow."""
    hass.data[DOMAIN] = {"yaml_config": yaml}
    entry = MockConfigEntry(
        domain=DOMAIN, data={CONF_DB_URL: "postgresql://u:p@h/db"}, options=options
    )

    assert _resolve_settings(hass, entry).record_state_context is expected


def _writer(hass, mock_pool, **overrides):
    writer = ScribeWriter(
        hass, WriterConfig(db_url="postgresql://user:pass@host/db", **overrides)
    )
    writer._pool = mock_pool
    writer._entity_id_map = {"light.kitchen": 7}
    return writer


_QUEUED = {
    "type": "state",
    "time": datetime(2026, 8, 1, tzinfo=timezone.utc),
    "entity_id": "light.kitchen",
    "state": "on",
    "value": None,
    "attributes": {},
    "context_id": "ctx",
    "context_user_id": "user-1",
    "context_parent_id": None,
}


@pytest.mark.parametrize(
    ("enabled", "columns_present", "expected"),
    [
        # Off: COPY names what it always named, whatever the table has.
        (False, False, _BASE_COLUMNS),
        # On, but the columns could not be added at this start.
        (True, False, _BASE_COLUMNS),
        (True, True, _BASE_COLUMNS + _CONTEXT_COLUMNS),
    ],
)
async def test_copy_names_the_context_columns_only_when_they_are_written(
    hass, mock_pool, mock_db_connection, enabled, columns_present, expected
):
    writer = _writer(hass, mock_pool, record_state_context=enabled)
    writer._state_context_columns = columns_present

    rows = await writer._resolve_state_metadata_ids([dict(_QUEUED)])
    await writer._copy_batch(rows, [])

    call = mock_db_connection.copy_records_to_table.call_args
    assert call.kwargs["columns"] == expected
    assert len(call.kwargs["records"][0]) == len(expected)
    if columns_present:
        assert call.kwargs["records"][0][5:] == ("ctx", "user-1", None)


async def test_off_never_alters_states_raw(hass, mock_pool, mock_db_connection):
    """The schema of anyone who leaves the option alone is not touched."""
    writer = _writer(hass, mock_pool)

    await writer._init_states_table(mock_db_connection)

    statements = [c.args[0] for c in mock_db_connection.execute.call_args_list]
    assert not [s for s in statements if "ALTER TABLE states_raw" in s]
    assert not [
        c
        for c in mock_db_connection.fetchval.call_args_list
        if "pg_attribute" in c.args[0]
    ]
    assert not writer._state_context_columns


async def test_on_adds_only_what_is_missing(hass, mock_pool, mock_db_connection):
    """The ALTER takes an exclusive lock: a start with nothing to add skips it."""
    writer = _writer(hass, mock_pool, record_state_context=True)

    async def three_present(sql, *args):
        return 3 if "pg_attribute" in sql else None

    mock_db_connection.fetchval.side_effect = three_present
    await writer._init_states_table(mock_db_connection)

    statements = [c.args[0] for c in mock_db_connection.execute.call_args_list]
    assert not [s for s in statements if "ALTER TABLE states_raw" in s]
    assert writer._state_context_columns


async def test_a_refused_alter_keeps_states_recording(
    hass, mock_pool, mock_db_connection, caplog
):
    """Anything but a lock timeout is logged; the schema build carries on."""
    writer = _writer(hass, mock_pool, record_state_context=True)

    async def none_present(sql, *args):
        return 0 if "pg_attribute" in sql else None

    async def refuse_alter(sql, *args):
        if sql.startswith("ALTER TABLE states_raw"):
            raise RuntimeError("must be owner of table states_raw")

    mock_db_connection.fetchval.side_effect = none_present
    mock_db_connection.execute.side_effect = refuse_alter

    await writer._init_states_table(mock_db_connection)

    assert not writer._state_context_columns
    assert "Could not add the context columns" in caplog.text
