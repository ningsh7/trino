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
package io.trino.filesystem.switching;

import io.trino.filesystem.FileSystemContext;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;

import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

public final class SwitchingFileSystemFactory
        implements TrinoFileSystemFactory
{
    private final Function<Location, TrinoFileSystemFactory> loader;

    public SwitchingFileSystemFactory(Function<Location, TrinoFileSystemFactory> loader)
    {
        this.loader = requireNonNull(loader, "loader is null");
    }

    @Override
    public TrinoFileSystem create(ConnectorSession session)
    {
        return create(FileSystemContext.of(session));
    }

    @Override
    public TrinoFileSystem create(ConnectorIdentity identity)
    {
        return create(FileSystemContext.of(identity));
    }

    @Override
    public TrinoFileSystem create(Supplier<ConnectorIdentity> identitySupplier)
    {
        return create(FileSystemContext.of(identitySupplier));
    }

    @Override
    public TrinoFileSystem create(FileSystemContext context)
    {
        return new SwitchingFileSystem(context, loader);
    }
}
