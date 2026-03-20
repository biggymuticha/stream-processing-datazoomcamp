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
            lpep_pickup_datetime    BIGINT,
            lpep_dropoff_datetime   BIGINT,

            -- Convert epoch ms → TIMESTAMP for windowing
            event_timestamp AS TO_TIMESTAMP_LTZ(lpep_pickup_datetime, 3),

            -- 5-second watermark tolerance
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
# SINK: Write hourly tip totals to PostgreSQL
# ─────────────────────────────────────────────────────────────
def create_sink(t_env):
    table_name = "green_trips_hourly_tips"

    sink_ddl = f"""
        CREATE TABLE {table_name} (
            window_start    TIMESTAMP(3),
            window_end      TIMESTAMP(3),
            total_tip       DOUBLE,

            -- PRIMARY KEY on window_start only
            -- (no location grouping — this is across ALL locations)
            PRIMARY KEY (window_start) NOT ENFORCED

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
# MAIN: Source → 1-hour tumbling window → sink
# ─────────────────────────────────────────────────────────────
def run_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)

    # Must be 1 — single partition topic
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

                -- Sum tip_amount across ALL locations for this hour
                -- No PULocationID in GROUP BY — entire hour is one row
                SUM(tip_amount) AS total_tip

            FROM TABLE(
                TUMBLE(
                    TABLE {source},
                    DESCRIPTOR(event_timestamp),
                    INTERVAL '1' HOUR          -- 1-hour fixed buckets
                )
            )

            -- Only group by time window, not location
            -- Every trip in this hour contributes to one total
            GROUP BY
                window_start,
                window_end

        """).wait()

    except Exception as e:
        print(f"Flink job failed: {e}")


if __name__ == "__main__":
    run_job()