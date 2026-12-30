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

import com.google.inject.Inject;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import jakarta.annotation.PreDestroy;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

import static io.trino.plugin.maxcompute.MaxComputeConfig.ReadMode.ARROW;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

final class MaxComputePageSourceProvider
        implements ConnectorPageSourceProvider
{
    private final MaxComputeClient client;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore permits;
    private final long limit;
    private final Optional<BufferAllocator> root;

    @Inject
    MaxComputePageSourceProvider(MaxComputeClient client, MaxComputeConfig config)
    {
        this.client = client;
        permits = new Semaphore(config.getMaxReadersPerNode(), true);
        limit = config.getReadMode() == ARROW ? config.getArrowMemoryPerReader().toBytes() : 0;
        root = limit == 0 ? Optional.empty() : Optional.of(new RootAllocator(Math.multiplyExact(limit, config.getMaxReadersPerNode())));
    }

    @Override
    public ConnectorPageSource createPageSource(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorSplit split,
            ConnectorTableHandle table,
            Optional<ConnectorTableCredentials> credentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            MemoryContext memory)
    {
        if (credentials.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "MaxCompute uses catalog credentials");
        }
        MaxComputeTable handle = (MaxComputeTable) table;
        MaxComputeSplit range = (MaxComputeSplit) split;
        var reader = new MaxComputeReader(handle, range, columns.stream().map(MaxComputeColumn.class::cast).toList());
        return new MaxComputePageSource(client, reader, executor, permits, root, limit, memory, client.tunnel(session, handle, range.scanId(), true));
    }

    @PreDestroy
    public void shutdown()
    {
        executor.close();
        root.ifPresent(BufferAllocator::close);
    }
}
