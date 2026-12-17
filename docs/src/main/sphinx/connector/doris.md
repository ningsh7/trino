# Doris connector

The Doris connector allows querying tables in an external
[Apache Doris](https://doris.apache.org/) cluster. The connector is purpose-built
for Doris and plans reads through Doris FE before fetching data with Arrow
Flight SQL.

It focuses on Doris-native query planning, metadata lookup, and pushdown for
analytical reads.

## Requirements

To connect to Doris, you need:

- A Doris cluster with FE query planning and Arrow Flight SQL enabled.
- Network access from the Trino coordinator and workers to Doris FE HTTP or HTTPS,
  JDBC, and Flight SQL endpoints.
- Doris credentials with permission to read metadata and query data.

## Remote operation auditing

Use [remote operation auditing](/admin/remote-operation-audit) to correlate
Doris JDBC metadata access, FE HTTP or HTTPS planning, and Flight SQL execution with
the original Trino user and query. Configure `remote-operation-audit.enabled=true`
in the catalog to enable structured JSON events on the Trino nodes.

## Connector architecture

The connector uses three Doris interfaces:

- Doris FE HTTP or HTTPS endpoints from `doris.fenodes` for split planning.
- Doris FE JDBC from `doris.jdbc-url` for metadata lookup and, when needed,
  Arrow Flight SQL port discovery.
- Doris Arrow Flight SQL for table reads.

If `doris.flight-sql-port` is not configured, the connector discovers the port
from `SHOW FRONTENDS`.

## Configuration

To configure the Doris connector, create a catalog properties file in
`etc/catalog`, for example `example.properties`, with the following contents:

```text
connector.name=doris
doris.fenodes=fe1.example.net:8030,fe2.example.net:8030
doris.jdbc-url=jdbc:mysql://fe1.example.net:9030
doris.username=trino
doris.password=secret
```

The configuration properties are:

:::{list-table} Doris configuration properties
:widths: 30, 20, 50
:header-rows: 1

* - Property name
  - Required
  - Description
* - `doris.fenodes`
  - Yes
  - Comma-separated FE addresses for split planning. Use `https://host:port`
    for HTTPS. Both `host:port` and `http://host:port` use HTTP.
* - `doris.jdbc-url`
  - Yes
  - Doris FE JDBC URL used for metadata access and Flight SQL port discovery.
* - `doris.username`
  - No
  - Doris username used for FE HTTP basic auth, JDBC metadata access, and
    Flight SQL sessions.
* - `doris.password`
  - No
  - Doris password used with `doris.username`.
* - `doris.flight-sql-port`
  - No
  - Explicit Doris Flight SQL port. The default is `0`, which enables
    automatic discovery from `SHOW FRONTENDS`.
* - `doris.largeint-mapping`
  - No
  - Mapping for Doris `LARGEINT`. Valid values are `VARCHAR`, `DECIMAL`, and `NUMBER`.
    The default is `VARCHAR`.
* - `doris.max-splits-per-query`
  - No
  - Maximum number of splits to generate per query. Reduces scheduling overhead
    for small queries. The default is `64`.
* - `doris.min-tablets-per-split`
  - No
  - Minimum number of tablets per split when consolidating. The default is `1`.
* - `doris.flight-sql-connection-pool-enabled`
  - No
  - Enable Flight SQL connection pooling across queries. The default is `true`.
* - `doris.flight-sql-connection-pool-size`
  - No
  - Maximum connections per endpoint in the Flight SQL connection pool. The
    default is `8`.
* - `doris.flight-sql-connection-idle-timeout-seconds`
  - No
  - Flight SQL connection idle timeout in seconds. The default is `300` (5 minutes).
:::

To protect FE planning requests and their Basic authentication credentials,
configure every FE address with HTTPS and ensure the JVM trusts the FE
certificates. For example, set the following catalog property.

```properties
doris.fenodes=https://fe1.example.net:8443,https://fe2.example.net:8443
```

The scheme applies only to FE planning requests. JDBC and Arrow Flight SQL
use separate connections.

If Flight SQL auto-discovery is not available in your Doris deployment, set
`doris.flight-sql-port` explicitly.

If you create multiple catalog properties files, Trino creates one Doris
catalog for each file. The catalog name is the filename without the
`.properties` suffix.

## Flight SQL troubleshooting

Flight SQL errors include the underlying cause when available. For connection
errors, inspect the ports reported by `SHOW FRONTENDS` and `SHOW BACKENDS`.
The FE can return backend (BE) addresses to the client. Verify that each BE
has `arrow_flight_sql_port` enabled and that the Trino nodes can reach the
advertised addresses.

## Metadata behavior

The Doris connector exposes Doris metadata through Trino's lowercase identifier
model.

- Each Doris database appears as a Trino schema.
- `SHOW SCHEMAS` excludes Doris internal schemas such as
  `information_schema`, `__internal_schema`, and `mysql`.
- Empty user schemas remain visible in `SHOW SCHEMAS`.
- `SHOW TABLES` only lists readable Doris base tables whose engine is reported
  as `OLAP` or `DORIS`.
- Mixed-case Doris schema and table names are resolved back to the remote Doris
  names during reads, as long as the lowercase name is unique.

Objects that differ only by case are not addressable separately because Trino
normalizes identifiers to lowercase.

## Type mapping

The connector supports Doris-to-Trino type mapping.

### Doris to Trino type mapping

:::{list-table} Doris to Trino type mapping
:widths: 30, 30, 40
:header-rows: 1

* - Doris type
  - Trino type
  - Notes
* - `BOOLEAN`, `BOOL`
  - `BOOLEAN`
  -
* - `TINYINT`
  - `BOOLEAN` or `TINYINT`
  - Doris boolean aliases exposed as `TINYINT(1)` or boolean metadata map to
    `BOOLEAN`.
* - `SMALLINT`
  - `SMALLINT`
  -
* - `INT`, `INTEGER`
  - `INTEGER`
  -
* - `BIGINT`
  - `BIGINT`
  -
* - `BIGINT UNSIGNED`
  - `DECIMAL(20, 0)`
  -
* - `LARGEINT`
  - `VARCHAR`, `DECIMAL(38, 0)`, or `NUMBER`
  - Set `doris.largeint-mapping=NUMBER` to read the full signed 128-bit range
    as numbers. Values with 39 digits exceed the precision of `DECIMAL(38, 0)`.
* - `DECIMAL`, `DECIMALV2`, `DECIMALV3`, `DECIMAL32`, `DECIMAL64`,
    `DECIMAL128`, `DECIMAL128I`, `DECIMAL256`
  - `DECIMAL(p, s)` or `VARCHAR`
  - Maps to `VARCHAR` when Doris precision cannot fit in Trino `DECIMAL`, when
    precision metadata is missing, or when the Doris declaration is invalid for
    Trino.
* - `FLOAT`
  - `REAL`
  -
* - `DOUBLE`
  - `DOUBLE`
  -
* - `CHAR(n)`
  - `CHAR(n)`
  -
* - `VARCHAR(n)`
  - `VARCHAR(n)`
  -
* - `DATE`, `DATEV2`
  - `DATE`
  -
* - `DATETIME`
  - `TIMESTAMP(p)`
  - The connector keeps the precision from Doris type metadata when it is
    available.
* - `DATETIMEV2`
  - `TIMESTAMP(p)`
  - Precision is capped at `6`. The connector prefers Doris type definitions over
    generic JDBC metadata so `DATETIMEV2(3)` remains `TIMESTAMP(3)`.
* - `STRING`, `JSON`, `JSONB`, `IPV4`, `IPV6`
  - `VARCHAR`
  - These values are read textually.
:::

### Unsupported Doris types

The following Doris types are not supported by the connector yet:

- `ARRAY`
- `MAP`
- `STRUCT`
- `VARIANT`
- `BITMAP`
- `HLL`
- `QUANTILE_STATE`
- `AGG_STATE`

These types fail fast with a `NOT_SUPPORTED` error during metadata access, for
example in `SHOW COLUMNS` or `DESCRIBE`, instead of silently coercing the value
to `VARCHAR`.

## Querying Doris

The Doris connector provides a schema for every Doris database. You can inspect
available objects with standard metadata commands:

```sql
SHOW SCHEMAS FROM example;
SHOW TABLES FROM example.tpch;
DESCRIBE example.tpch.nation;
SHOW COLUMNS FROM example.tpch.nation;
```

You can query Doris tables with Trino `SELECT` statements:

```sql
SELECT nationkey, name
FROM example.tpch.nation
WHERE nationkey < 5
ORDER BY nationkey;
```

If you used a different catalog properties filename, use that catalog name
instead of `example`.

## SQL support

The connector provides read access to Doris metadata and table data. In
addition to the [globally available](sql-globally-available) and
[read operation](sql-read-operations) statements, the connector supports
metadata inspection such as `SHOW SCHEMAS`, `SHOW TABLES`, `SHOW COLUMNS`, and
`DESCRIBE`.

Only readable Doris OLAP base tables are exposed. Internal system objects and
non-OLAP tables are filtered from metadata listings.

Write operations such as `INSERT`, `CREATE TABLE`, `DELETE`, `UPDATE`, and
`MERGE` are not supported.

Join pushdown and passthrough SQL are not supported.

## Performance

The connector includes several Doris-specific performance features.

### Table statistics

The connector exposes table row-count estimates from Doris
`INFORMATION_SCHEMA.TABLES` when they are available. These estimates can help
Trino's cost-based optimizer choose better plans.

### Pushdown

The connector supports pushdown for a number of operations:

- projection
- predicate filters on supported boolean, integer, decimal, date, short
  timestamp, character, and varchar types
- {ref}`limit-pushdown`
- {ref}`topn-pushdown`

{ref}`Aggregate pushdown <aggregation-pushdown>` is supported for the following
functions:

- {func}`avg`
- {func}`count`
- {func}`max`
- {func}`min`
- {func}`sum`

`COUNT(DISTINCT ...)` pushdown is supported for character, integer, decimal,
date, timestamp, and boolean columns.

Simple widening casts introduced by Trino's planner are recognized for `AVG`
pushdown, such as averaging an integer expression widened to `BIGINT` or
`DOUBLE`.

Pushdown stays conservative for correctness. For example, the following still
run in Trino:

- Filters on `REAL` and `DOUBLE` domains.
- `min` and `max` over character data.
- Aggregates with `FILTER`, `ORDER BY`, or unsupported distinct shapes.
- Joins.
- Reads from unsupported complex Doris types.

## Doris and MySQL connectors

Apache Doris also exposes a MySQL-compatible endpoint, so some deployments can
be queried with the {doc}`mysql` connector. The Doris connector differs in two
important ways:

- It uses Doris FE query planning plus Arrow Flight SQL for reads instead of
  the generic MySQL JDBC path.
- It is tuned for Doris-specific metadata handling,
  case resolution, and pushdown behavior.

Use the Doris connector when you want Doris-native read planning and Flight SQL
execution. Use the MySQL connector only if you specifically need generic
MySQL-compatible behavior rather than Doris-native integration.
