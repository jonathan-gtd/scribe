# Scribe Database Structure & Querying Guide

Scribe is a long-term storage integration for Home Assistant. It stores entity states in a PostgreSQL/TimescaleDB database. This guide explains the database schema and how to query it — for example from Grafana.

---

## Tables & Views Overview

| Name | Type | Description |
|---|---|---|
| `states_raw` | Table (Hypertable) | All recorded state values |
| `entities` | Table | Registry of all HA entities |
| `devices` | Table | Physical devices |
| `areas` | Table | Rooms / zones |
| `integrations` | Table | HA integrations (platforms) |
| `users` | Table | HA user accounts |
| `states` | View | Convenience join of `states_raw` + `entities` |
| `states_for(entity_id)` | Function | The same five columns for one entity — what to use for `ORDER BY … LIMIT` |
| `states_hourly` | View | Hourly summary per entity — only with `enable_rollups` |
| `states_daily` | View | Daily summary per entity — only with `enable_rollups` |

---

## Table Details

### `states_raw` — The measurements

The core time-series table. Every state change recorded by Scribe ends up here. It is a **TimescaleDB hypertable**, meaning it is automatically partitioned into chunks by time for performance. You never interact with the chunks directly — `states_raw` behaves like a normal table.

| Column | Type | Description |
|---|---|---|
| `time` | `timestamptz` | Timestamp of the state change |
| `metadata_id` | `integer` | Foreign key → `entities.id` |
| `state` | `text` | Raw state string (e.g. `"on"`, `"unavailable"`) |
| `value` | `double precision` | Numeric value, if applicable |
| `attributes` | `jsonb` | HA entity attributes at time of recording |
| `context_id` | `text` | What caused the change: the Home Assistant context, as in `events`. Only with `record_state_context` |
| `context_user_id` | `text` | The user behind it, when there is one → `users.user_id`. Only with `record_state_context` |
| `context_parent_id` | `text` | The context that triggered it, for an automation or a script. Only with `record_state_context` |

> `metadata_id` is the only link to the entity name. Always JOIN with `entities` to filter by `entity_id`.

> The three `context_*` columns exist once `record_state_context` has been turned on, and are NULL for the states recorded before that. Turning the option off stops filling them; the columns and what they hold stay. See [Where a state change came from](#where-a-state-change-came-from).

---

### `entities` — The entity registry

One row per Home Assistant entity. Scribe assigns each entity a numeric `id` which is used as the foreign key in `states_raw`.

| Column | Type | Description |
|---|---|---|
| `id` | `integer` | Internal numeric ID (used in `states_raw.metadata_id`) |
| `entity_id` | `text` | HA entity ID, e.g. `sensor.ping_de_jitter` |
| `name` | `text` | Friendly name |
| `domain` | `text` | HA domain, e.g. `sensor`, `binary_sensor` |
| `platform` | `text` | Integration platform, e.g. `mqtt` |
| `device_id` | `text` | FK → `devices.device_id` |
| `area_id` | `text` | FK → `areas.area_id` |
| `capabilities` | `jsonb` | HA entity capabilities |
| `unique_id` | `text` | HA unique ID |

---

### `devices` — Physical devices

One row per physical device registered in HA. A device can have multiple entities.

| Column | Type | Description |
|---|---|---|
| `device_id` | `text` | HA device ID |
| `name` | `text` | Device name |
| `name_by_user` | `text` | User-assigned name |
| `manufacturer` | `text` | e.g. `Shelly`, `FoxESS` |
| `model` | `text` | Device model |
| `sw_version` | `text` | Firmware version |
| `area_id` | `text` | FK → `areas.area_id` |
| `primary_config_entry` | `text` | FK → `integrations.entry_id` |

---

### `areas` — Rooms and zones

Mirrors the HA area registry. Relevant if you want to group entities or devices by room.

| Column | Type | Description |
|---|---|---|
| `area_id` | `text` | HA area ID |
| `name` | `text` | e.g. `Living Room`, `Office` |
| `picture` | `text` | Optional picture URL |

---

### `integrations` — HA config entries

One row per integration loaded in HA.

| Column | Type | Description |
|---|---|---|
| `entry_id` | `text` | HA config entry ID |
| `domain` | `text` | Integration domain, e.g. `mqtt`, `foxess_modbus` |
| `title` | `text` | Human-readable title |
| `state` | `text` | Current state of the integration |
| `source` | `text` | How it was set up (e.g. `user`, `import`) |

---

### `users` — HA user accounts

Mirrors the HA user registry. Not relevant for time-series queries.

---

### `states` — Convenience view

A pre-built JOIN of `states_raw` and `entities`. Exposes `entity_id` directly so no manual JOIN is needed.

```sql
-- Approximate definition
SELECT s.time, e.entity_id, s.state, s.value, s.attributes
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
```

---

### `states_for(entity_id)` — The view, for one entity

A function returning the same five columns as `states`, for the entity you name:

```sql
SELECT * FROM states_for('sensor.outside_temperature')
WHERE time <= '2026-10-10 00:00:00' AND value IS NOT NULL
ORDER BY time DESC
LIMIT 1;
```

**Use it for any query about one entity that wants few rows** — the latest value, the value at a point in time, the last ten readings. The `states` view cannot answer those quickly: it has to resolve `entity_id` for every row it returns, which puts the filter on `entity_id` *above* the join, so `ORDER BY time DESC LIMIT 1` reads and sorts the whole history of every entity before the `LIMIT` throws it away. Measured on two years of history: **4.2 s through the view, 20 ms through the function.**

PostgreSQL inlines a one-statement SQL function into the query that calls it, so your `WHERE` and your `LIMIT` reach `states_raw` itself: TimescaleDB walks the chunks newest-first and stops at the first row that matches. It is the hand-written `metadata_id` lookup below, without the hand-writing.

A query already written against the view only needs its `FROM` changed — the returned `entity_id` is the argument, so an `entity_id = '…'` left in the `WHERE` still holds:

```sql
SELECT * FROM states_for('sensor.outside_temperature')
WHERE entity_id = 'sensor.outside_temperature'   -- still true, costs nothing
  AND time <= '2026-10-10 00:00:00'
ORDER BY time DESC LIMIT 1;
```

It is created next to the view, whenever Scribe records states. An unknown entity returns no rows.

---

### `states_hourly` and `states_daily` — Summaries

Created only when `enable_rollups` is on. They are views over two TimescaleDB **continuous aggregates**, which the database keeps up to date as states arrive. A chart over years reads thousands of rows here instead of millions in `states_raw`.

| Column | Type | Description |
|---|---|---|
| `entity_id` | `text` | The entity |
| `bucket` | `timestamptz` | Start of the hour (or of the day) |
| `value_avg` | `double precision` | Average of the numeric states in that bucket |
| `value_min` | `double precision` | Lowest |
| `value_max` | `double precision` | Highest |
| `samples` | `bigint` | How many states the row stands for |

Only numeric states are summarised: the average of `on` and `off` means nothing. A bucket with no numeric state has no row.

```sql
-- Two years of daily temperatures, in one quick query
SELECT bucket, value_avg, value_min, value_max
FROM states_daily
WHERE entity_id = 'sensor.outside_temperature'
  AND bucket > now() - interval '2 years'
ORDER BY bucket;
```

The tables underneath are `states_hourly_raw` and `states_daily_raw`, keyed by `metadata_id` — the same relationship `states_raw` has with `states`. Query the views unless you need the join yourself.

They hold nothing that is not derived from `states_raw`: turning the option off drops them, turning it on rebuilds them from the history.

---

## Entity Relationships

```
integrations
      │
      │ platform / domain
      ▼
  entities ──────────────────────── states_raw
  (entity_id, device_id, area_id)   (time, metadata_id, value, ...)
      │
      ├──→ devices (device_id)
      │        │
      │        └──→ areas (area_id)
      │
      └──→ areas (area_id)

users  →  standalone, no relation to measurements
```

---

## Querying

### Find an entity ID

```sql
SELECT id, entity_id, name
FROM entities
WHERE entity_id LIKE '%ping%';
```

### Query a single metric (using the view)

The simplest approach — no JOIN required:

```sql
SELECT time, value
FROM states
WHERE entity_id = 'sensor.ping_de_jitter'
ORDER BY time DESC
LIMIT 100;
```

### Query a single metric (using the raw table)

Preferred for large time ranges — TimescaleDB can use chunk pruning more efficiently:

```sql
SELECT s.time, s.value
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
WHERE e.entity_id = 'sensor.ping_de_jitter'
ORDER BY s.time DESC
LIMIT 100;
```

### The latest value at or before a point in time

The one query the view is bad at, and what `states_for()` is there for:

```sql
SELECT time, value
FROM states_for('sensor.ping_de_jitter')
WHERE time <= '2026-10-10 00:00:00' AND value IS NOT NULL
ORDER BY time DESC
LIMIT 1;
```

The same shape serves "the last state before the house was armed", "the meter reading at midnight" and every `LAST_VALUE`-style lookup. Through the `states` view this takes seconds and gets slower as the database grows; here it reads one row.

### Grafana query (with time filter)

```sql
SELECT s.time AS "time", s.value AS "Jitter (ms)"
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
WHERE e.entity_id = 'sensor.ping_de_jitter'
AND $__timeFilter(s.time)
ORDER BY s.time;
```

### Query multiple metrics as columns (pivot)

Useful when you want all metrics for one host in a single result:

```sql
SELECT
    date_trunc('second', s.time)                                              AS time,
    MAX(CASE WHEN e.entity_id = 'sensor.ping_de_jitter'    THEN s.value END) AS jitter,
    MAX(CASE WHEN e.entity_id = 'sensor.ping_de_round_min' THEN s.value END) AS round_trip_min,
    MAX(CASE WHEN e.entity_id = 'sensor.ping_de_round_max' THEN s.value END) AS round_trip_max,
    MAX(CASE WHEN e.entity_id = 'sensor.ping_de_round_avg' THEN s.value END) AS round_trip_avg
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
WHERE e.entity_id IN (
    'sensor.ping_de_jitter',
    'sensor.ping_de_round_min',
    'sensor.ping_de_round_max',
    'sensor.ping_de_round_avg'
)
AND $__timeFilter(s.time)
GROUP BY date_trunc('second', s.time)
HAVING COUNT(DISTINCT e.entity_id) = 4
ORDER BY time;
```

`HAVING COUNT(DISTINCT e.entity_id) = 4` ensures only complete sets (all 4 metrics arrived) are returned.

### Query all entities of a device

```sql
SELECT e.entity_id, e.name, s.time, s.value
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
JOIN devices d ON d.device_id = e.device_id
WHERE d.name = 'My Device Name'
AND s.time > now() - interval '1 hour'
ORDER BY s.time DESC;
```

### Query all entities in a room

```sql
SELECT e.entity_id, e.name, s.time, s.value
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
JOIN areas a ON a.area_id = e.area_id
WHERE a.name = 'Living Room'
AND s.time > now() - interval '1 hour'
ORDER BY s.time DESC;
```

### Where a state change came from

With `record_state_context: true`, each state carries the Home Assistant context of the change that set it, and `context_id` joins the same column of `events` (with `record_events: true`): the `call_service` behind it, the `automation_triggered` that ran it.

```sql
SELECT s.time, s.state, s.value,
       u.name        AS user_name,
       ev.event_type AS caused_by,      -- call_service, automation_triggered, …
       ev.event_data
FROM states_raw s
JOIN entities e ON e.id = s.metadata_id
LEFT JOIN users u ON u.user_id = s.context_user_id
LEFT JOIN events ev
       ON ev.context_id = s.context_id
      AND ev.event_type IN ('call_service', 'automation_triggered', 'script_started')
      -- The cause comes first: this keeps the lookup to the chunks around it.
      AND ev.time BETWEEN s.time - interval '1 hour' AND s.time
WHERE e.entity_id = 'light.kitchen'
ORDER BY s.time DESC
LIMIT 20;
```

How to read the three columns:

| `context_user_id` | `context_parent_id` | Usually |
|---|---|---|
| set | — | A user, from the UI or the API |
| — | set | An automation or a script; `context_parent_id` is the context that triggered it — follow it to the state change or event behind it |
| — | — | The device or the integration itself |

---

## Notes

- **`state` vs `value`**: Numeric sensors populate `value`; non-numeric states (e.g. `on`/`off`, `unavailable`) are stored in `state`. Both can be set simultaneously.
- **`attributes`**: Contains the full HA attribute dict as JSONB at time of recording (unit, device class, friendly name, etc.). Query example: `attributes->>'unit_of_measurement'`.
- **Performance**: For Grafana dashboards covering large time ranges, always use `states_raw` + explicit JOIN rather than the `states` view, and make sure the `$__timeFilter` is on `s.time` so TimescaleDB can prune chunks effectively. For a query about a single entity that returns few rows — `ORDER BY time DESC LIMIT …` — use `states_for('…')`, which the planner can push the `LIMIT` through.
