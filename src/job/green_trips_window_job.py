from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment


# ─────────────────────────────────────────────────────────────
# SOURCE: Read green-trips topic from Redpanda
# ─────────────────────────────────────────────────────────────
def create_green_trips_source(t_env):
    table_name = "green_trips_source"

    source_ddl = f"""
        CREATE TABLE {table_name} (
            PULocationID            INTEGER,
            DOLocationID            INTEGER,
            passenger_count         DOUBLE,
            trip_distance           DOUBLE,
            tip_amount              DOUBLE,
            total_amount            DOUBLE,

            -- These are epoch milliseconds (BIGINT), NOT strings
            lpep_pickup_datetime    BIGINT,
            lpep_dropoff_datetime   BIGINT,

            -- Convert epoch ms to TIMESTAMP for windowing
            -- '3' means milliseconds precision
            event_timestamp AS TO_TIMESTAMP_LTZ(lpep_pickup_datetime, 3),

            -- Watermark: 5 seconds tolerance for late arrivals
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND

        ) WITH (
            'connector'                     = 'kafka',
            'properties.bootstrap.servers'  = 'redpanda:29092',
            'topic'                         = 'green-trips',
            'scan.startup.mode'             = 'earliest-offset',
            'properties.auto.offset.reset'  = 'earliest',
            'format'                        = 'json'
        );
    """

    t_env.execute_sql(source_ddl)
    return table_name

# ─────────────────────────────────────────────────────────────
# SINK: Write windowed trip counts to PostgreSQL
# ─────────────────────────────────────────────────────────────
def create_sink(t_env):
    table_name = "green_trips_5min_window"

    sink_ddl = f"""
        CREATE TABLE {table_name} (
            window_start    TIMESTAMP(3),
            PULocationID    INTEGER,
            num_trips       BIGINT,

            -- PRIMARY KEY (NOT ENFORCED) enables upsert mode in JDBC connector
            -- If late events arrive after a window closes, Flink sends a
            -- corrected count and PostgreSQL updates the row instead of duplicating
            PRIMARY KEY (window_start, PULocationID) NOT ENFORCED

        ) WITH (
            'connector'     = 'jdbc',
            'url'           = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name'    = '{table_name}',
            'username'      = 'postgres',
            'password'      = 'postgres',
            'driver'        = 'org.postgresql.Driver'
        );
    """

    t_env.execute_sql(sink_ddl)
    return table_name


# ─────────────────────────────────────────────────────────────
# MAIN: Source → 5-min tumbling window → Sink
# ─────────────────────────────────────────────────────────────
def run_job():
    env = StreamExecutionEnvironment.get_execution_environment()

    # Snapshot state every 10s: saves Kafka offsets + open window state
    # Allows recovery from failure without reprocessing from scratch
    env.enable_checkpointing(10 * 1000)

    # CRITICAL: green-trips has only 1 partition
    # parallelism > 1 creates idle subtasks that never receive data,
    # which blocks the watermark from advancing → windows never close
    # → nothing is ever written to PostgreSQL
    env.set_parallelism(1)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    try:
        source = create_green_trips_source(t_env)
        sink   = create_sink(t_env)

        t_env.execute_sql(f"""
            INSERT INTO {sink}

            SELECT
                window_start,
                PULocationID,
                COUNT(*) AS num_trips

            FROM TABLE(
                TUMBLE(
                    TABLE {source},
                    DESCRIPTOR(event_timestamp),  -- column with WATERMARK defined on it
                    INTERVAL '5' MINUTE           -- 5-minute non-overlapping windows
                )
            )

            GROUP BY
                window_start,
                PULocationID

        """).wait()

    except Exception as e:
        print(f"Flink job failed: {e}")


if __name__ == "__main__":
    run_job()