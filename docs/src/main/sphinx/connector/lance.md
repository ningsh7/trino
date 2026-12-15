# Lance connector

The Lance connector reads and writes Lance datasets through a Lance namespace.
To use a directory namespace, create `etc/catalog/lance.properties` with a
warehouse location accessible to the coordinator and all workers:

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
```

Add `--add-opens=java.base/java.nio=ALL-UNNAMED` to `etc/jvm.config` on
each node for Apache Arrow memory access. Restart Trino and run
`SHOW SCHEMAS FROM lance` to list the namespaces in the warehouse.
