"""Constants for the Scribe integration."""

DOMAIN = "scribe"
CONF_DB_HOST = "db_host"
CONF_DB_PORT = "db_port"
CONF_DB_USER = "db_user"
CONF_DB_PASSWORD = "db_password"
CONF_DB_NAME = "db_name"
CONF_DB_URL = "db_url"
CONF_DB_SCHEMA = "db_schema"
CONF_DB_SSL = "db_ssl"
CONF_SSL_ROOT_CERT = "ssl_root_cert"
CONF_SSL_CERT_FILE = "ssl_cert_file"
CONF_SSL_KEY_FILE = "ssl_key_file"
CONF_CHUNK_TIME_INTERVAL = "chunk_time_interval"
CONF_COMPRESS_AFTER = "compress_after"
CONF_RETENTION_STATES = "retention_states"
CONF_RETENTION_EVENTS = "retention_events"
CONF_INCLUDE_DOMAINS = "include_domains"
CONF_INCLUDE_ENTITIES = "include_entities"
CONF_INCLUDE_ENTITY_GLOBS = "include_entity_globs"
CONF_EXCLUDE_DOMAINS = "exclude_domains"
CONF_EXCLUDE_ENTITIES = "exclude_entities"
CONF_EXCLUDE_ENTITY_GLOBS = "exclude_entity_globs"
CONF_INCLUDE_LABELS = "include_labels"
CONF_EXCLUDE_LABELS = "exclude_labels"
CONF_EXCLUDE_ATTRIBUTES = "exclude_attributes"
CONF_RECORD_STATES = "record_states"
CONF_RECORD_EVENTS = "record_events"
CONF_RECORD_STATE_CONTEXT = "record_state_context"
CONF_BATCH_SIZE = "batch_size"
CONF_FLUSH_INTERVAL = "flush_interval"
CONF_MAX_QUEUE_SIZE = "max_queue_size"


# Statistics configuration
CONF_ENABLE_STATS_CHUNK = "enable_stats_chunk"
CONF_ENABLE_STATS_SIZE = "enable_stats_size"
CONF_ENABLE_STATS_IO = "enable_stats_io"
# How often the I/O sensors publish a value, in seconds. They are read from
# the writer's counters, so this costs nothing to compute — but every change
# is a row Scribe records about itself, which is why it is not 30 seconds.
CONF_STATS_IO_INTERVAL = "stats_io_interval"
CONF_STATS_CHUNK_INTERVAL = "stats_chunk_interval"
CONF_STATS_SIZE_INTERVAL = "stats_size_interval"

# What a `scribe.query` call is allowed to cost. Both are deliberately
# generous defaults rather than limits anyone should have to raise, and both
# are there so a careless query cannot take Home Assistant down with it.
CONF_QUERY_TIMEOUT = "query_timeout"
DEFAULT_QUERY_TIMEOUT = 60  # seconds
CONF_QUERY_MAX_ROWS = "query_max_rows"
DEFAULT_QUERY_MAX_ROWS = 20_000

CONF_BUFFER_ON_FAILURE = "buffer_on_failure"

DEFAULT_CHUNK_TIME_INTERVAL = "7 days"
DEFAULT_COMPRESS_AFTER = "7 days"
# Empty means no retention policy: Scribe keeps history forever unless asked
# otherwise. Retention *drops* chunks, so it can never be on by default.
DEFAULT_RETENTION_STATES = ""
DEFAULT_RETENTION_EVENTS = ""
DEFAULT_DB_PORT = 5432
DEFAULT_DB_USER = "scribe"
DEFAULT_DB_NAME = "scribe"
# Empty means "wherever the connection already points": Scribe leaves
# search_path alone and keeps using the database's own default (public,
# unless the DSN or the role says otherwise).
DEFAULT_DB_SCHEMA = ""
DEFAULT_DB_SSL = False
DEFAULT_RECORD_STATES = True
DEFAULT_RECORD_EVENTS = False
# The Home Assistant context of each state change — what caused it — in three
# columns of states_raw named as in `events`, so the two join. Off by default:
# three more columns on the largest table, for a question not everyone asks.
DEFAULT_RECORD_STATE_CONTEXT = False
DEFAULT_BATCH_SIZE = 500
DEFAULT_FLUSH_INTERVAL = 30  # seconds
DEFAULT_MAX_QUEUE_SIZE = 10000
DEFAULT_TABLE_NAME_STATES = "states"
DEFAULT_TABLE_NAME_EVENTS = "events"

DEFAULT_ENABLE_STATS_CHUNK = False
DEFAULT_ENABLE_STATS_SIZE = False
DEFAULT_ENABLE_STATS_IO = False
DEFAULT_STATS_IO_INTERVAL = 60  # seconds
DEFAULT_STATS_CHUNK_INTERVAL = 60  # minutes
DEFAULT_STATS_SIZE_INTERVAL = 60  # minutes

DEFAULT_BUFFER_ON_FAILURE = True

CONF_ENABLE_AREAS = "enable_table_areas"
DEFAULT_ENABLE_AREAS = True

CONF_ENABLE_DEVICES = "enable_table_devices"
DEFAULT_ENABLE_DEVICES = True

CONF_ENABLE_INTEGRATIONS = "enable_table_integrations"
DEFAULT_ENABLE_INTEGRATIONS = True

CONF_ENABLE_USERS = "enable_table_users"
DEFAULT_ENABLE_USERS = True

# Hourly and daily summaries of states_raw, maintained by TimescaleDB itself.
# Off by default: they are derived data, and a database that does not need them
# should not carry them.
CONF_ENABLE_ROLLUPS = "enable_rollups"
DEFAULT_ENABLE_ROLLUPS = False

CONF_INCLUDE_EVENTS = "include_events"
CONF_EXCLUDE_EVENTS = "exclude_events"
