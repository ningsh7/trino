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

import io.trino.spi.connector.ConnectorSplit;

import java.util.List;
import java.util.UUID;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;

public record MaxComputeSplit(String project, String table, List<String> partition, String downloadId, long totalRows, long start, long count, String schemaHash, UUID scanId)
        implements ConnectorSplit
{
    public MaxComputeSplit
    {
        partition = List.copyOf(partition);
        if (downloadId.isBlank() || start < 0 || count <= 0 || start > totalRows || count > totalRows - start) {
            throw new IllegalArgumentException("Invalid download range or session");
        }
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return instanceSize(MaxComputeSplit.class) + instanceSize(UUID.class) + estimatedSizeOf(project) + estimatedSizeOf(table) +
                estimatedSizeOf(downloadId) + estimatedSizeOf(schemaHash) + estimatedSizeOf(partition, value -> estimatedSizeOf(value));
    }

    @Override
    public String toString()
    {
        return table + " start=" + start + " count=" + count;
    }
}
