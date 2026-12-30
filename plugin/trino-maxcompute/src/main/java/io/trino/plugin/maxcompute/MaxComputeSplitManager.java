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
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import jakarta.annotation.PreDestroy;

import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.concurrent.TimeUnit.SECONDS;

final class MaxComputeSplitManager
        implements ConnectorSplitManager
{
    private final MaxComputeClient client;
    private final MaxComputeConfig config;
    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(
            4,
            4,
            0,
            SECONDS,
            new ArrayBlockingQueue<>(64),
            daemonThreadsNamed("maxcompute-planner-%s"));

    @Inject
    MaxComputeSplitManager(MaxComputeClient client, MaxComputeConfig config)
    {
        this.client = client;
        this.config = config;
    }

    @Override
    public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorTableHandle handle, Set<ColumnHandle> dynamicFilterColumns, Constraint constraint)
    {
        MaxComputeTable table = (MaxComputeTable) handle;
        return new MaxComputeSplitSource(client, config, executor, session, table, MaxComputeMetadata.partitions(table, constraint));
    }

    @PreDestroy
    public void shutdown()
    {
        executor.shutdownNow();
    }
}
