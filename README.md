# Stream Processing DataZoomCamp

This project demonstrates stream processing using Apache Flink, Redpanda (Kafka-compatible), and PostgreSQL. It processes green taxi trip data in real-time, computing windowed aggregations like trip counts and tip totals.

## Prerequisites

- Docker and Docker Compose
- Python 3.12 (Flink doesn't work with 3.13)
- uv package manager

## Setup

### 1. Install uv and Initialize Project

```bash
# Install uv
pip install uv

# Initialize project with Python 3.12
uv init -p 3.12

# Add dependencies
uv add kafka-python pandas pyarrow jupyter tqdm
```

### 2. Configure Bash Prompt (Optional)

Edit `~/.bashrc` to set a custom prompt:

```bash
nano ~/.bashrc
```

Find the line with `PS1=` and comment it out, then add:

```bash
PS1="> "
```

Reload bash:

```bash
source ~/.bashrc
```

### 3. Set Up Docker Services

Create `docker-compose.yml` with the following content:

```yaml
services:
  redpanda:
    image: redpandadata/redpanda:v25.3.9
    command:
      - redpanda
      - start
      - --smp
      - '1'
      - --reserve-memory
      - 0M
      - --overprovisioned
      - --node-id
      - '1'
      - --kafka-addr
      - PLAINTEXT://0.0.0.0:29092,OUTSIDE://0.0.0.0:9092
      - --advertise-kafka-addr
      - PLAINTEXT://redpanda:29092,OUTSIDE://localhost:9092
      - --pandaproxy-addr
      - PLAINTEXT://0.0.0.0:28082,OUTSIDE://0.0.0.0:8082
      - --advertise-pandaproxy-addr
      - PLAINTEXT://redpanda:28082,OUTSIDE://localhost:8082
      - --rpc-addr
      - 0.0.0.0:33145
      - --advertise-rpc-addr
      - redpanda:33145
    ports:
      - 8082:8082
      - 9092:9092
      - 28082:28082
      - 29092:29092

  postgres:
    image: postgres:18
    restart: on-failure
    environment:
      - POSTGRES_DB=postgres
      - POSTGRES_USER=postgres
      - POSTGRES_PASSWORD=postgres
    ports:
      - "5432:5432"

  jobmanager:
    build:
      context: .
      dockerfile: ./Dockerfile.flink
    image: pyflink-workshop
    pull_policy: never
    expose:
      - "6123"
    ports:
      - "8081:8081"
    volumes:
      - ./:/opt/flink/usrlib
      - ./src/:/opt/src
    command: jobmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: jobmanager
        jobmanager.memory.process.size: 1600m

  taskmanager:
    image: pyflink-workshop
    pull_policy: never
    expose:
      - "6121"
      - "6122"
    volumes:
      - ./:/opt/flink/usrlib
      - ./src/:/opt/src
    depends_on:
      - jobmanager
    command: taskmanager --taskmanager.registration.timeout 5 min
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: jobmanager
        taskmanager.memory.process.size: 1728m
        taskmanager.numberOfTaskSlots: 15
        parallelism.default: 3
```

### 4. Create Flink Configuration Files

Create `Dockerfile.flink`:

```dockerfile
FROM flink:2.2.0-scala_2.12-java17

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/

WORKDIR /opt/pyflink
COPY pyproject.flink.toml pyproject.toml
RUN uv python install 3.12 && uv sync
ENV PATH="/opt/pyflink/.venv/bin:$PATH"

# Download connector libraries
WORKDIR /opt/flink/lib
RUN wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-json/2.2.0/flink-json-2.2.0.jar; \
    wget https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/4.0.1-2.0/flink-sql-connector-kafka-4.0.1-2.0.jar; \
    wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-core/4.0.0-2.0/flink-connector-jdbc-core-4.0.0-2.0.jar; \
    wget https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-postgres/4.0.0-2.0/flink-connector-jdbc-postgres-4.0.0-2.0.jar; \
    wget https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.10/postgresql-42.7.10.jar

COPY flink-config.yaml /opt/flink/conf/config.yaml

WORKDIR /opt/flink
```

Create `flink-config.yaml`:

```yaml
blob:
  server:
    port: '6124'
taskmanager:
  memory:
    process:
      size: 1728m
    jvm-metaspace:
      size: 512m
  bind-host: 0.0.0.0
  numberOfTaskSlots: 15
jobmanager:
  execution:
    failover-strategy: region
  rpc:
    address: jobmanager
    port: 6123
  memory:
    process:
      size: 1600m
  bind-host: 0.0.0.0
query:
  server:
    port: '6125'
parallelism:
  default: 1
rest:
  address: 0.0.0.0
env:
  java:
    opts:
      all: >-
        --add-exports=java.rmi/sun.rmi.registry=ALL-UNNAMED
        --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED
        --add-opens=java.base/java.lang=ALL-UNNAMED
        --add-opens=java.base/java.net=ALL-UNNAMED
        --add-opens=java.base/java.io=ALL-UNNAMED
        --add-opens=java.base/java.nio=ALL-UNNAMED
        --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
        --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
        --add-opens=java.base/java.text=ALL-UNNAMED
        --add-opens=java.base/java.time=ALL-UNNAMED
        --add-opens=java.base/java.util=ALL-UNNAMED
        --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
        --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
        --add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED
```

Create `pyproject.flink.toml`:

```toml
[project]
name = "pyflink-workshop"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "apache-flink==2.2.0",
]
```

### 5. Start Services

```bash
# Start Redpanda
docker compose up redpanda -d

# Verify Redpanda is running
docker compose ps

# Check Redpanda version
docker exec -it stream-processing-datazoomcamp-redpanda-1 rpk version

# Start PostgreSQL
docker compose up postgres -d

# Start all services (including Flink)
docker compose up --build -d

# Verify all services are running
docker compose ps
```

### 6. Set Up PostgreSQL Tables

Connect to PostgreSQL:

```bash
# Via Docker
docker compose exec postgres psql -U postgres -d postgres

# Or with pgcli
uvx pgcli -h localhost -p 5432 -U postgres -d postgres
```

Create tables:

```sql
-- For 5-minute tumbling window
DROP TABLE IF EXISTS green_trips_5min_window;
CREATE TABLE green_trips_5min_window (
    window_start    TIMESTAMP,
    PULocationID    INTEGER,
    num_trips       BIGINT,
    PRIMARY KEY (window_start, PULocationID)
);

-- For session window
DROP TABLE IF EXISTS green_trips_session_window;
CREATE TABLE green_trips_session_window (
    window_start    TIMESTAMP,
    window_end      TIMESTAMP,
    PULocationID    INTEGER,
    num_trips       BIGINT,
    PRIMARY KEY (window_start, PULocationID)
);

-- For hourly tips
DROP TABLE IF EXISTS green_trips_hourly_tips;
CREATE TABLE green_trips_hourly_tips (
    window_start    TIMESTAMP,
    window_end      TIMESTAMP,
    total_tip       DOUBLE PRECISION,
    PRIMARY KEY (window_start)
);
```

### 7. Download Data and Create Models

Start Jupyter Lab:

```bash
uv run jupyter lab
```

In a notebook cell, download and prepare data:

```python
import pandas as pd

url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"
columns = ['lpep_pickup_datetime','lpep_dropoff_datetime','PULocationID','DOLocationID','passenger_count','trip_distance','tip_amount','total_amount']
df = pd.read_parquet(url, columns=columns).head(1000)
df.head()
```

Create `notebooks/models.py`:

```python
import json
import dataclasses
from dataclasses import dataclass

@dataclass
class Ride:
    lpep_pickup_datetime: int  # epoch milliseconds
    lpep_dropoff_datetime: int  # epoch milliseconds
    PULocationID: int
    DOLocationID: int
    passenger_count: int
    trip_distance: float
    tip_amount: float
    total_amount: float

def ride_from_row(row):
    return Ride(
        lpep_pickup_datetime=int(row['lpep_pickup_datetime'].timestamp() * 1000),
        lpep_dropoff_datetime=int(row['lpep_dropoff_datetime'].timestamp() * 1000),
        PULocationID=int(row['PULocationID']),
        DOLocationID=int(row['DOLocationID']),
        passenger_count=int(row['passenger_count']),
        trip_distance=float(row['trip_distance']),
        tip_amount=float(row['tip_amount']),
        total_amount=float(row['total_amount']),
    )

def ride_serializer(ride):
    ride_dict = dataclasses.asdict(ride)
    ride_json = json.dumps(ride_dict).encode('utf-8')
    return ride_json

def ride_deserializer(data):
    json_str = data.decode('utf-8')
    ride_dict = json.loads(json_str)
    return Ride(**ride_dict)
```

### 8. Create Kafka Topic

```bash
# Delete old topic if exists
docker exec -it stream-processing-datazoomcamp-redpanda-1 rpk topic delete green-trips

# Create new topic
docker exec -it stream-processing-datazoomcamp-redpanda-1 rpk topic create green-trips
```

### 9. Run Producer

In `notebooks/producer.ipynb`, run the cells to send data to Kafka:

```python
from kafka import KafkaProducer
from models import Ride, ride_from_row, ride_serializer
import time
from tqdm.notebook import tqdm

# Create producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=ride_serializer
)

topic_name = 'green-trips'
t0 = time.time()

# Send rides
for _, row in tqdm(df.iterrows(), total=len(df), desc="Sending Trips"):
    ride = ride_from_row(row)
    producer.send(topic_name, value=ride)
    time.sleep(0.01)

producer.flush(timeout=10)
t1 = time.time()
print(f'Done! Processed {len(df)} rows in {(t1 - t0):.2f} seconds')
```

### 10. Create Flink Job Files

Create the following files in `src/job/`:

- `green_trips_window_job.py` (5-minute tumbling window)
- `green_trips_session_job.py` (session window)
- `green_trips_hourly_tips_job.py` (hourly tips aggregation)

(The code for these files is provided in the original notes - copy them as shown)

### 11. Run Flink Jobs

Ensure the `src/` directory exists:

```bash
mkdir -p src/job
```

Submit jobs:

```bash
# 5-minute window job
docker exec -it stream-processing-datazoomcamp-jobmanager-1 \
    flink run -py /opt/src/job/green_trips_window_job.py

# Session window job
docker exec -it stream-processing-datazoomcamp-jobmanager-1 \
    flink run -py /opt/src/job/green_trips_session_job.py

# Hourly tips job
docker exec -it stream-processing-datazoomcamp-jobmanager-1 \
    flink run -py /opt/src/job/green_trips_hourly_tips_job.py
```

### 12. Monitor and Query Results

- Flink UI: http://localhost:8081
- Check messages in topic: `docker exec -it stream-processing-datazoomcamp-redpanda-1 rpk topic consume green-trips --num 5`

Query PostgreSQL for results:

```sql
-- 5-minute window results
SELECT PULocationID, num_trips
FROM green_trips_5min_window
ORDER BY num_trips DESC
LIMIT 3;

-- Session window results
SELECT
    PULocationID,
    num_trips AS trips_in_longest_session
FROM green_trips_session_window
ORDER BY num_trips DESC
LIMIT 1;

-- Hourly tips results
SELECT
    window_start,
    window_end,
    ROUND(total_tip::NUMERIC, 2) AS total_tip
FROM green_trips_hourly_tips
ORDER BY total_tip DESC
LIMIT 5;
```

### 13. Git Setup

```bash
git init
git add .
git status
git commit -m "Initial commit - stream processing"
git push -u origin main
```

## Architecture

The project processes green taxi trip data from Kafka through Flink streaming jobs that perform windowed aggregations and write results to PostgreSQL:

- **Source**: Redpanda (Kafka-compatible) topic `green-trips`
- **Processing**: Apache Flink with PyFlink API
- **Sink**: PostgreSQL database
- **Windows**: Tumbling (5-min, 1-hour), Session (5-min gap)

## Notes

- All Flink jobs use parallelism=1 due to single-partition topic
- Watermarks are set with 5-second tolerance for late arrivals
- Checkpointing every 10 seconds for fault tolerance
- Jobs use upsert mode for handling late events