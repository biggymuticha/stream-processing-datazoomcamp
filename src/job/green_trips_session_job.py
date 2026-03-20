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

            -- Epoch milliseconds as confirmed from topic inspection
            lpep_pickup_datetime    BIGINT,
            lpep_dropoff_datetime   BIGINT,

            -- Convert epoch ms → TIMESTAMP for windowing
            event_timestamp AS TO_TIMESTAMP_LTZ(lpep_pickup_datetime, 3),

            -- 5-second watermark tolerance for late arrivals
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
# SINK: Write session window results to PostgreSQL
# ─────────────────────────────────────────────────────────────
def create_sink(t_env):
    table_name = "green_trips_session_window"

    sink_ddl = f"""
        CREATE TABLE {table_name} (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            PULocationID    INTEGER,
            num_trips       BIGINT,

            -- PRIMARY KEY enables upsert so late events
            -- correct already-published window results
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
# MAIN: Source → session window → sink
# ─────────────────────────────────────────────────────────────
def run_job():
    env = StreamExecutionEnvironment.get_execution_environment()

    # Checkpoint every 10 seconds
    env.enable_checkpointing(10 * 1000)

    # MUST be 1 — green-trips has only 1 partition
    # Higher parallelism = idle subtasks = watermark never advances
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
        window_end,
        PULocationID,
        COUNT(*) AS num_trips

    FROM TABLE(
        -- Flink 2.x SESSION syntax: only 3 arguments
        -- (table, time_descriptor, gap_interval)
        -- No partition key argument supported
        SESSION(
            DATA => TABLE {source},
            KEY => DESCRIPTOR(PULocationID),
            TIMECOL => DESCRIPTOR(event_timestamp),
            GAP => INTERVAL '5' MINUTE
        )
    )

    GROUP BY
        window_start,
        window_end,
        PULocationID

""").wait()

    except Exception as e:
        print(f"Flink job failed: {e}")


if __name__ == "__main__":
    run_job()