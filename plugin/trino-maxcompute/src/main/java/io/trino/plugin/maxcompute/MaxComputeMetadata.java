/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.maxcompute;

import com.aliyun.odps.NoSuchObjectException;
import com.aliyun.odps.Table;
import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static io.trino.plugin.maxcompute.MaxComputeClient.failure;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Locale.ENGLISH;

final class MaxComputeMetadata
        implements ConnectorMetadata
{
    private static final String SCHEMA = "default";
    private final MaxComputeClient client;
    private final MaxComputeConfig config;
    private final Map<String, MaxComputeTable> tables = new HashMap<>();
    private final Map<String, String> names = new HashMap<>();

    @Inject
    MaxComputeMetadata(MaxComputeClient client, MaxComputeConfig config)
    {
        this.client = client;
        this.config = config;
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return List.of(SCHEMA);
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema)
    {
        if (schema.isPresent() && !SCHEMA.equals(schema.get())) {
            return List.of();
        }
        var scope = client.metadata(session, "ListTables");
        try {
            var iterator = client.service().tables().iterator(config.getProject());
            List<SchemaTableName> result = new ArrayList<>();
            while (iterator.hasNext()) {
                String name = iterator.next().getName();
                String normalized = name.toLowerCase(ENGLISH);
                String previous = names.putIfAbsent(normalized, name);
                if (previous != null && !previous.equals(name)) {
                    throw new TrinoException(NOT_SUPPORTED, "Ambiguous MaxCompute table " + normalized);
                }
                result.add(new SchemaTableName(SCHEMA, normalized));
            }
            scope.succeeded();
            return result;
        }
        catch (RuntimeException e) {
            scope.failed(e);
            throw failure("list tables", e);
        }
    }

    @Override
    public MaxComputeTable getTableHandle(ConnectorSession session, SchemaTableName name, Optional<ConnectorTableVersion> start, Optional<ConnectorTableVersion> end)
    {
        if (start.isPresent() || end.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "MaxCompute table versions are not supported");
        }
        if (!SCHEMA.equals(name.getSchemaName())) {
            return null;
        }
        return tables.computeIfAbsent(name.getTableName(), key -> load(session, names.getOrDefault(key, key)));
    }

    private MaxComputeTable load(ConnectorSession session, String name)
    {
        var scope = client.metadata(session, "GetTable " + name);
        try {
            Table table = client.service().tables().get(config.getProject(), name);
            table.reload();
            if (table.getType() != Table.TableType.MANAGED_TABLE || table.isTransactional() ||
                    table.isVirtualView() || table.isExternalTable()) {
                throw new TrinoException(NOT_SUPPORTED, "Only non-transactional MaxCompute managed tables are supported");
            }
            var schema = table.getSchema();
            if (!schema.getPartitionColumns().isEmpty() && !config.isPartitionedTablesEnabled()) {
                throw new TrinoException(NOT_SUPPORTED, "MaxCompute partitioned tables are disabled");
            }
            List<MaxComputeColumn> columns = new ArrayList<>();
            schema.getColumns().forEach(column -> columns.add(MaxComputeColumn.from(column, columns.size(), false)));
            schema.getPartitionColumns().forEach(column -> columns.add(MaxComputeColumn.from(column, columns.size(), true)));
            if (columns.stream().map(column -> column.metadata().getName()).distinct().count() != columns.size()) {
                throw new TrinoException(NOT_SUPPORTED, "Ambiguous MaxCompute column names");
            }
            var result = new MaxComputeTable(config.getProject(), table.getName(), columns, MaxComputeTable.fingerprint(schema), TupleDomain.all());
            scope.succeeded();
            return result;
        }
        catch (NoSuchObjectException e) {
            scope.failed(e);
            return null;
        }
        catch (Exception e) {
            scope.failed(e);
            throw failure("load table", e);
        }
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle handle)
    {
        MaxComputeTable table = (MaxComputeTable) handle;
        return new ConnectorTableMetadata(new SchemaTableName(SCHEMA, table.name()), table.columns().stream().map(MaxComputeColumn::metadata).toList());
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle handle)
    {
        Map<String, ColumnHandle> result = new LinkedHashMap<>();
        ((MaxComputeTable) handle).columns().forEach(column -> result.put(column.metadata().getName(), column));
        return result;
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle table, ColumnHandle column)
    {
        return ((MaxComputeColumn) column).metadata();
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(ConnectorSession session, Optional<String> schema, UnaryOperator<Set<SchemaTableName>> filter)
    {
        return filter.apply(Set.copyOf(listTables(session, schema))).stream()
                .flatMap(name -> {
                    try {
                        var table = getTableHandle(session, name, Optional.empty(), Optional.empty());
                        if (table != null) {
                            return Stream.of(RelationColumnsMetadata.forTable(name, getTableMetadata(session, table).getColumns()));
                        }
                    }
                    catch (TrinoException e) {
                        if (!e.getErrorCode().equals(NOT_SUPPORTED.toErrorCode())) {
                            throw e;
                        }
                    }
                    return Stream.<RelationColumnsMetadata>empty();
                })
                .iterator();
    }

    static TupleDomain<ColumnHandle> partitions(MaxComputeTable table, Constraint constraint)
    {
        return table.domain().intersect(constraint.getSummary().filter((key, _) -> ((MaxComputeColumn) key).partition()));
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
    {
        var table = (MaxComputeTable) handle;
        var domain = partitions(table, constraint);
        if (domain.equals(table.domain())) {
            return Optional.empty();
        }
        var updated = new MaxComputeTable(table.project(), table.name(), table.columns(), table.schemaHash(), domain);
        return Optional.of(new ConstraintApplicationResult<>(updated, constraint.getSummary(), constraint.getExpression(), false));
    }
}
