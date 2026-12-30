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

import com.aliyun.odps.TableSchema;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.predicate.TupleDomain;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

public record MaxComputeTable(String project, String name, List<MaxComputeColumn> columns, String schemaHash, TupleDomain<ColumnHandle> domain)
        implements ConnectorTableHandle
{
    public MaxComputeTable
    {
        columns = List.copyOf(columns);
    }

    List<MaxComputeColumn> keys()
    {
        return columns.stream().filter(MaxComputeColumn::partition).toList();
    }

    static String fingerprint(TableSchema schema)
    {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (var column : schema.getColumns()) {
                digest.update(column.getName().getBytes(UTF_8));
                digest.update((byte) 0);
                digest.update(column.getTypeInfo().getTypeName().getBytes(UTF_8));
                digest.update((byte) 0);
            }
            return HexFormat.of().formatHex(digest.digest());
        }
        catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    @Override
    public String toString()
    {
        return project + "." + name;
    }
}
