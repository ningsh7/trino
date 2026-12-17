# Paimon connector

The Paimon connector reads and writes Apache Paimon tables. To use a filesystem
catalog on a shared local filesystem, mount the warehouse at the same path on
the coordinator and every worker. Create `etc/catalog/paimon.properties`:

```properties
connector.name=paimon
warehouse=file:///srv/paimon
fs.local.enabled=true
local.location=/
```

The Trino service account needs read access to query the warehouse and write
access to modify tables. Run `SHOW SCHEMAS FROM paimon` to list its databases.
