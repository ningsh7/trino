# MaxCompute connector

The MaxCompute connector provides read-only access to managed, non-transactional
tables through the ODPS Java SDK and Classic TableTunnel. It does not execute
remote SQL or use Open Storage sessions. Each catalog exposes one project as
the Trino schema `default`. The connector uses two-level project and table
names on the server.

## Configuration

Install the plugin on the coordinator and every worker. Make both endpoints
reachable from every node. Set the credential environment variables on each
node and create `etc/catalog/mc.properties`:

```properties
connector.name=maxcompute
maxcompute.project=example_project
maxcompute.endpoint=https://service.example.org/api
maxcompute.tunnel-endpoint=https://dt.example.org
maxcompute.access-id=${ENV:MC_ACCESS_ID}
maxcompute.access-key=${ENV:MC_ACCESS_SECRET}
maxcompute.identity-label=mc-reader
remote-operation-audit.enabled=true
```

Use a read-only account. The service endpoint includes the API path. Omit
the Tunnel endpoint to use project routing. Use HTTPS where available. Check
that the hostname returned by routing resolves on all nodes.

| Property | Default | Description |
|---|---|---|
| `maxcompute.project` | Required | Remote project name, including its original case. |
| `maxcompute.endpoint` | Required | Service URI. |
| `maxcompute.tunnel-endpoint` | Automatic | Classic Tunnel URI. |
| `maxcompute.access-id` | Required | Access key ID. |
| `maxcompute.access-key` | Required | Access key secret. |
| `maxcompute.identity-label` | Unset | Non-secret account alias. Required for remote operation auditing. |
| `maxcompute.read-mode` | `RECORD` | Use `RECORD` or `ARROW`. There is no automatic fallback. |
| `maxcompute.partitioned-tables-enabled` | `false` | Enable scans of leaf partitions. |
| `maxcompute.rows-per-split` | `100000` | Maximum row count per split. |
| `maxcompute.max-partitions-per-scan` | `1000` | Limit on partitions after pruning. |
| `maxcompute.max-enumerated-partitions` | `10000` | Limit on partitions before pruning. Must cover the previous limit. |
| `maxcompute.max-splits-per-scan` | `100000` | Maximum split count per scan. |
| `maxcompute.max-readers-per-node` | `8` | Concurrent readers per node per catalog, from 1 to 1024. |
| `maxcompute.connect-timeout` | `10s` | Connection timeout from 1 to 300 seconds. |
| `maxcompute.read-timeout` | `60s` | Socket read timeout from 1 to 300 seconds. |
| `maxcompute.arrow-memory-per-reader` | `128MB` | Maximum Arrow allocation per active reader. |

For Arrow, include `--add-opens=java.base/java.nio=ALL-UNNAMED` in
`etc/jvm.config` on all nodes and restart. Budget direct memory for all
concurrent readers across catalogs. Record mode does not require this option.

## Queries

```sql
SHOW SCHEMAS FROM mc;
SHOW TABLES FROM mc.default;
DESCRIBE mc.default.example_table;
SELECT count(*) FROM mc.default.example_table;
```

The coordinator creates one download session per selected partition, or one
per unpartitioned scan. Workers restore that session and read disjoint row
ranges. The connector requests projected columns and prunes partitions using
static predicates. Trino reapplies filters. Even a zero-column scan reads an
anchor column. Limits fail the scan instead of truncating the results.

## Type mapping

| MaxCompute | Trino |
|---|---|
| BOOLEAN, TINYINT, SMALLINT, BIGINT, DOUBLE, DATE | Same type |
| INT | INTEGER |
| FLOAT | REAL |
| STRING, VARCHAR | Unbounded VARCHAR |
| BINARY | VARBINARY |
| DECIMAL(p,s) | DECIMAL(p,s) with precision up to 38 |
| DATETIME | TIMESTAMP(3) WITH TIME ZONE in UTC |
| TIMESTAMP | TIMESTAMP(9) WITH TIME ZONE in UTC |

Unsupported columns prevent access to the table. Partition keys must map to
VARCHAR, INTEGER or BIGINT. Partition values must consist of letters, digits,
underscores, periods, colons, plus signs or hyphens. Verify date and time
semantics with the project owner before rollout. Views, external tables,
writes, versioned reads and three-level names are unsupported. Use frozen
partitions when cross-partition consistency matters. Separate sessions do not
provide an atomic snapshot across partitions.

## Auditing

Enable `remote-operation-audit.enabled` to correlate Trino users and query IDs
with download sessions and range reads. The execution user is the configured
alias for the shared account. It does not impersonate the Trino user. Use
`remote-operation-audit.metadata-enabled=true` for metadata operations.
Disabling `remote-operation-audit.read-enabled` suppresses range reads but
retains split planning events. Remote operations are API calls, so use the
Trino query event with the same query ID to locate the original SQL.
