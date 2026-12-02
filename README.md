# Kafka Connect Sink for IoTDB

A Kafka Connect sink that writes record batches to Apache IoTDB through the Table REST v1 API and its `insertTablet` endpoint.

## Requirements

- Java 8 or newer
- A Kafka Connect worker compatible with the Connect API 3.7
- An IoTDB 2.x server with the Table model and REST service enabled

## Build and test

Run the offline unit tests and build the shaded plugin archive:

```sh
mvn test
mvn package
```

The build produces `target/kafka-connect-iotdb.jar`. The Kafka Connect API is supplied by the worker; the remaining runtime libraries are included in the archive.

To install the plugin, place the archive in a dedicated directory under the worker's `plugin.path`, then restart the worker. Submit the connector configuration through the worker's connector management endpoint.

## Connector configuration

The sample configuration is in `config/connect-iotdb.properties`. It expects JSON records with `ts`, `device`, `site`, `current`, and `voltage` fields. Replace the endpoint, credentials, database, and topic for your deployment. Keep the password in a worker-supported secret provider rather than committing it to a configuration file.

```properties
name=iotdb-sink
connector.class=io.github.wendaoji.iotdb.IoTDBSinkConnector
tasks.max=1
topics=measurements

iotdb.url=https://localhost:18080
iotdb.user=root
iotdb.password=<secret>
iotdb.database=telemetry
iotdb.table=meters
iotdb.columns=device:STRING:TAG,site:STRING:ATTRIBUTE,current:DOUBLE:FIELD,voltage:INT32:FIELD
iotdb.time.field=ts
iotdb.timestamp.precision=ms
iotdb.auto.create=false
iotdb.batch.size=250
iotdb.timeout.ms=10000
iotdb.max.retries=2
iotdb.retry.backoff.ms=250
```

Set `iotdb.auto.create=true` to create the database and table when absent. Otherwise, create them before starting the connector. The table uses `time` as its timestamp column; configured `iotdb.columns` entries define the remaining table columns as comma-separated `name:type:category` values. Supported types are `STRING`, `TEXT`, `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `TIMESTAMP`, and `DATE`; categories are `TAG`, `ATTRIBUTE`, and `FIELD`. `TAG` and `ATTRIBUTE` columns must use `STRING`, and at least one `FIELD` is required.

Records may be JSON text, JSON bytes, maps, or Kafka Connect `Struct` values. A `TAG` value must be present; nullable attributes and fields are written as null. When `iotdb.time.field` is empty, the Kafka record timestamp is used. Otherwise, the configured field must contain an integer in the selected precision or an ISO-8601 instant that aligns with that precision. Supported precision values are `ms`, `us`, and `ns`.

Rows are sent in tablets of up to `iotdb.batch.size`. `iotdb.timeout.ms` bounds each HTTP connection and response wait. Transport failures are retried up to `iotdb.max.retries`, with `iotdb.retry.backoff.ms` between attempts. Server-side errors and invalid records fail the task rather than being silently discarded. Kafka Connect may replay a batch after task recovery; use stable timestamps and keys appropriate for your ingestion flow.

## Verification

The default suite uses a local HTTP test server and requires no running IoTDB instance. To enable the live round-trip test, set `IOTDB_TEST_URL`, `IOTDB_TEST_USER`, and `IOTDB_TEST_PASSWORD` to an isolated test service before running `mvn test`.
