# Flink Kotlin Hello World

Small Apache Flink streaming example written in Kotlin. The app creates an in-memory stream, uppercases each record, and prints the results.

## What it does

- Builds a `StreamExecutionEnvironment`
- Creates a stream from three hardcoded strings
- Maps each value to uppercase
- Prints the output and executes the Flink job

Current input:

```text
hello
flink
from kotlin
```

Current output:

```text
HELLO
FLINK
FROM KOTLIN
```

## Project layout

- `src/main/kotlin/Main.kt` - application entry point
- `pom.xml` - Maven build, Kotlin compiler, and Flink dependencies
- `docker-compose.yml` - local Flink JobManager and TaskManager services
- `mise.toml` - helper task for packaging and submitting the job to Docker

## Requirements

- Java 17
- Maven 3.9+
- Docker Desktop, if you want to run the local Flink cluster
- Optional: `mise`, if you want to use the included task runner

## Build

```bash
mvn package
```

The shaded application jar is created in `target/flink-kotlin-hello-world-1.0-SNAPSHOT.jar`.

## Run tests

Run the full test suite with Maven:

```bash
mvn test
```

This runs `src/test/kotlin/org/example/MainTest.kt` and verifies the sample Flink job uppercases the expected records.

## Run locally with Maven

```bash
mvn exec:java
```

## Run with a local Flink cluster

Start the cluster:

```bash
docker compose up -d
```

Submit the job with `mise`:

```bash
mise run flink:submit
```

Or run the same steps manually:

```bash
mvn package -DskipTests
docker cp target/flink-kotlin-hello-world-1.0-SNAPSHOT.jar flink-jobmanager:/tmp/flink-job.jar
docker exec flink-jobmanager /opt/flink/bin/flink run --detached -c org.example.MainKt /tmp/flink-job.jar
```

Open the Flink UI at `http://localhost:8081`.

## Notes

- The example sets parallelism to `1` to keep local output easy to read.
- The project currently includes the Kafka connector dependency, but the sample job does not use Kafka yet.
