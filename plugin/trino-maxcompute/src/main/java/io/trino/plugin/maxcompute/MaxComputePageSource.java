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

import io.trino.plugin.base.audit.RemoteOperationAuditScope;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import org.apache.arrow.memory.BufferAllocator;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.trino.plugin.maxcompute.MaxComputeClient.failure;

final class MaxComputePageSource
        implements ConnectorPageSource
{
    private final MaxComputeClient client;
    private final MaxComputeReader reader;
    private final Executor executor;
    private final Semaphore permits;
    private final Optional<BufferAllocator> root;
    private final long limit;
    private final MemoryContext memory;
    private final RemoteOperationAuditScope audit;
    private final AtomicBoolean released = new AtomicBoolean();

    private CompletableFuture<Page> pending;
    private boolean acquired;
    private volatile boolean closed;
    private volatile long bytes;
    private volatile long nanos;
    private long rows;

    MaxComputePageSource(
            MaxComputeClient client,
            MaxComputeReader reader,
            Executor executor,
            Semaphore permits,
            Optional<BufferAllocator> root,
            long limit,
            MemoryContext memory,
            RemoteOperationAuditScope audit)
    {
        this.client = client;
        this.reader = reader;
        this.executor = executor;
        this.permits = permits;
        this.root = root;
        this.limit = limit;
        this.memory = memory;
        this.audit = audit;
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return pending == null ? NOT_BLOCKED : pending;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (closed) {
            return null;
        }
        if (pending == null) {
            memory.setBytes(limit + 2L * 1024 * 1024);
            pending = CompletableFuture.supplyAsync(this::read, executor);
        }
        if (!pending.isDone()) {
            return null;
        }
        try {
            Page page = pending.join();
            pending = null;
            if (page != null) {
                rows += page.getPositionCount();
            }
            if (reader.isFinished()) {
                close();
            }
            return page == null ? null : SourcePage.create(page);
        }
        catch (CompletionException e) {
            audit.failed(e.getCause());
            close();
            throw failure("read range", e.getCause());
        }
    }

    private Page read()
    {
        long start = System.nanoTime();
        try {
            if (!acquired) {
                while (!closed && !acquired) {
                    acquired = permits.tryAcquire(100, java.util.concurrent.TimeUnit.MILLISECONDS);
                }
                if (closed) {
                    return null;
                }
                reader.open(client, root, limit);
            }
            Page page = reader.next();
            bytes = reader.bytes();
            return page;
        }
        catch (Exception | LinkageError e) {
            var sanitized = failure("read range", e);
            audit.failed(sanitized);
            release();
            throw sanitized;
        }
        finally {
            nanos += System.nanoTime() - start;
        }
    }

    private void release()
    {
        if (released.compareAndSet(false, true)) {
            try {
                reader.close();
                audit.complete(rows, null, null);
            }
            catch (Exception e) {
                audit.failed(e);
                throw failure("close reader", e);
            }
            finally {
                if (acquired) {
                    permits.release();
                }
            }
        }
    }

    @Override
    public void close()
    {
        if (!closed) {
            closed = true;
            memory.setBytes(0);
            // An in-flight SDK call owns the vectors until it returns.
            if (pending != null && !pending.isDone()) {
                pending.whenComplete((_, _) -> release());
            }
            else {
                release();
            }
        }
    }

    @Override
    public boolean isFinished()
    {
        return closed;
    }

    @Override
    public long getCompletedBytes()
    {
        return bytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return nanos;
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(rows);
    }
}
