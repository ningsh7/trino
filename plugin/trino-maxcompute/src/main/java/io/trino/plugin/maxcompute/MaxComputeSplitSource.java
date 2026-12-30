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

import com.aliyun.odps.Partition;
import com.aliyun.odps.tunnel.TableTunnel;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.predicate.TupleDomain;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static io.trino.plugin.maxcompute.MaxComputeClient.failure;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_INVALID_SESSION;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_SCAN_LIMIT;

final class MaxComputeSplitSource
        implements ConnectorSplitSource
{
    private final MaxComputeClient client;
    private final MaxComputeConfig config;
    private final Executor executor;
    private final ConnectorSession session;
    private final MaxComputeTable table;
    private final TupleDomain<ColumnHandle> domain;
    private final UUID scan = UUID.randomUUID();
    private final List<MaxComputeColumn> keys;

    private volatile boolean finished;
    private CompletableFuture<List<ConnectorSplit>> pending;
    private Iterator<Partition> partitions;
    private int enumerated;
    private int matched;
    private long planned;
    private List<String> values;
    private String id;
    private long total;
    private long start;

    MaxComputeSplitSource(MaxComputeClient client, MaxComputeConfig config, Executor executor, ConnectorSession session, MaxComputeTable table, TupleDomain<ColumnHandle> domain)
    {
        this.client = client;
        this.config = config;
        this.executor = executor;
        this.session = session;
        this.table = table;
        this.domain = domain;
        this.keys = table.keys();
        finished = domain.isNone();
    }

    @Override
    public synchronized CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot snapshot)
    {
        if (finished) {
            return CompletableFuture.completedFuture(List.of());
        }
        if (pending != null && !pending.isDone()) {
            throw new IllegalStateException("Overlapping MaxCompute split requests");
        }
        pending = CompletableFuture.supplyAsync(() -> {
            try {
                return next(maxSize);
            }
            catch (Exception e) {
                throw failure("plan splits", e);
            }
        }, executor);
        return pending;
    }

    private List<ConnectorSplit> next(int maxSize)
            throws Exception
    {
        while (!finished && start == total) {
            if (!advance() || finished) {
                finished = true;
                return List.of();
            }
            var scope = client.tunnel(session, table, scan, false);
            try {
                var download = client.download(table, values, Optional.empty());
                if (download.getStatus() != TableTunnel.DownloadStatus.NORMAL) {
                    throw new TrinoException(MAXCOMPUTE_INVALID_SESSION, "MaxCompute session is not ready");
                }
                id = download.getId();
                total = download.getRecordCount();
                start = 0;
                long splits = splitCount(total, config.getRowsPerSplit());
                if (splits > config.getMaxSplitsPerScan() - planned) {
                    throw new TrinoException(MAXCOMPUTE_SCAN_LIMIT, "MaxCompute split limit exceeded");
                }
                planned += splits;
                scope.succeeded();
            }
            catch (Exception e) {
                scope.failed(e);
                throw e;
            }
        }
        List<ConnectorSplit> result = new ArrayList<>();
        while (!finished && result.size() < maxSize && start < total) {
            long count = Math.min(config.getRowsPerSplit(), total - start);
            result.add(new MaxComputeSplit(table.project(), table.name(), values, id, total, start, count, table.schemaHash(), scan));
            start += count;
        }
        if (keys.isEmpty() && start == total) {
            finished = true;
        }
        return result;
    }

    static long splitCount(long total, long target)
    {
        return total == 0 ? 0 : 1 + (total - 1) / target;
    }

    private boolean advance()
    {
        if (keys.isEmpty()) {
            if (values != null) {
                return false;
            }
            values = List.of();
            return true;
        }
        var scope = client.metadata(session, "ListPartitions " + table);
        try {
            if (partitions == null) {
                partitions = client.service().tables().get(table.project(), table.name()).getPartitionIterator();
            }
            while (!finished && partitions.hasNext()) {
                if (++enumerated > config.getMaxEnumeratedPartitions()) {
                    throw new TrinoException(MAXCOMPUTE_SCAN_LIMIT, "MaxCompute partition enumeration limit exceeded");
                }
                var spec = partitions.next().getPartitionSpec();
                values = keys.stream().map(key -> spec.get(key.name())).toList();
                if (spec.keys().size() != keys.size() || values.stream().anyMatch(java.util.Objects::isNull)) {
                    throw new TrinoException(MAXCOMPUTE_INVALID_SESSION, "Partition keys changed");
                }
                if (matches(keys, values, domain)) {
                    if (++matched > config.getMaxPartitionsPerScan()) {
                        throw new TrinoException(MAXCOMPUTE_SCAN_LIMIT, "Too many MaxCompute partitions, narrow the predicate");
                    }
                    scope.succeeded();
                    return true;
                }
            }
            scope.succeeded();
            return false;
        }
        catch (RuntimeException e) {
            scope.failed(e);
            throw e;
        }
    }

    static boolean matches(List<MaxComputeColumn> keys, List<String> values, TupleDomain<ColumnHandle> predicate)
    {
        if (predicate.isNone()) {
            return false;
        }
        var domains = predicate.getDomains().orElseThrow();
        for (int i = 0; i < keys.size(); i++) {
            var key = keys.get(i);
            var filter = domains.get(key);
            if (filter != null && !filter.includesNullableValue(key.parsePartition(values.get(i)))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public synchronized void close()
    {
        finished = true;
        if (pending != null) {
            pending.cancel(true);
        }
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }
}
