/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.trino;

import io.trino.filesystem.FileSystemContext;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorSession;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.trino.catalog.TrinoCatalog;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class TestPaimonFileSystemContext
{
    @Test
    void testTableReadsUseCurrentQuery(@TempDir Path root)
            throws Exception
    {
        List<FileSystemContext> reads = new CopyOnWriteArrayList<>();
        TrinoFileSystemFactory fileSystems = new TrinoFileSystemFactory()
        {
            @Override
            public TrinoFileSystem create(ConnectorIdentity identity)
            {
                throw new AssertionError("Missing query context");
            }

            @Override
            public TrinoFileSystem create(FileSystemContext context)
            {
                return new LocalFileSystem(root)
                {
                    @Override
                    public TrinoInputFile newInputFile(Location location)
                    {
                        reads.add(context);
                        return super.newInputFile(location);
                    }
                };
            }
        };
        TrinoMetadataFactory factory = new TrinoMetadataFactory(
                new Options(Map.of("warehouse", "local:///warehouse")), fileSystems);
        TrinoMetadata metadata = factory.create();
        ConnectorSession alice = session("alice");
        try (TrinoCatalog catalog = factory.openCatalog(alice)) {
            catalog.createDatabase("test", false);
            catalog.createTable(Identifier.create("test", "orders"),
                    Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
        }

        TrinoTableHandle handle = new TrinoTableHandle("test", "orders", Map.of());
        for (ConnectorSession session : List.of(alice, session("bob"), session("alice"))) {
            try {
                reads.clear();
                metadata.getTableMetadata(session, handle);
                assertThat(reads).containsOnly(FileSystemContext.of(session));
            }
            finally {
                metadata.cleanupQuery(session);
            }
        }
    }

    private static ConnectorSession session(String user)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.ofUser(user))
                .setTraceToken("trace-" + user)
                .build();
    }
}
