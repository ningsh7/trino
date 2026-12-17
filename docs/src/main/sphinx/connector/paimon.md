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

## HDFS identity and auditing

For an HDFS warehouse, configure the [HDFS file system](/object-storage/file-system-hdfs)
on each node. The following example uses a fixed service user on a cluster
with simple authentication.

```properties
connector.name=paimon
warehouse=hdfs://namenode:8020/warehouse/paimon
fs.hadoop.enabled=true
hive.hdfs.identity.mode=FIXED
hive.hdfs.fixed-user=hive_service
hive.hdfs.audit.enabled=true
```

The `io.trino.filesystem.hdfs.audit` logger records the Trino user, query ID,
HDFS execution user, operation, and path. Read auditing is enabled by default
when auditing is active. Set `hive.hdfs.audit.list-enabled=true` to include
directory listings. The JDBC setting `remote-operation-audit.enabled` does
not enable HDFS auditing.

If installing the plugin separately, unpack the matching `trino-hdfs` archive
into `plugin/paimon/`, preserving its `hdfs/` directory.
