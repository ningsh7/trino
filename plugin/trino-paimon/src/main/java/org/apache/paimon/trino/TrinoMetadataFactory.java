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

import com.google.inject.Inject;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.connector.ConnectorSession;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.options.Options;
import org.apache.paimon.security.SecurityContext;
import org.apache.paimon.table.Table;
import org.apache.paimon.trino.catalog.TrinoCatalog;

import java.util.Map;

/**
 * A factory to create {@link TrinoMetadata}.
 */
public class TrinoMetadataFactory
{
    private static final String HADOOP_CONF_PREFIX = "hadoop.";

    private final Options options;
    private final Configuration configuration;
    private final TrinoFileSystemFactory fileSystemFactory;

    @Inject
    public TrinoMetadataFactory(Options options, TrinoFileSystemFactory fileSystemFactory)
    {
        this.options = options;
        this.configuration = createHadoopConfiguration(options);
        this.fileSystemFactory = fileSystemFactory;
        // Paimon installs a process-wide Hadoop security context. Initialize it once per connector.
        try {
            SecurityContext.install(CatalogContext.create(options, configuration));
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to initialize Paimon security", e);
        }
    }

    public TrinoMetadata create()
    {
        return new TrinoMetadata(this);
    }

    public TrinoCatalog openCatalog(ConnectorSession session)
    {
        return new TrinoCatalog(options, configuration, fileSystemFactory, session);
    }

    Table loadTable(TrinoTableHandle handle, ConnectorSession session)
    {
        // Workers do not receive cleanupQuery. The resolved table retains its own TrinoFileIO.
        try (TrinoCatalog catalog = openCatalog(session)) {
            return handle.tableWithDynamicOptions(catalog, session);
        }
    }

    private static Configuration createHadoopConfiguration(Options options)
    {
        Map<String, String> optionMap = options.toMap();
        Configuration configuration = null;
        for (Map.Entry<String, String> entry : optionMap.entrySet()) {
            String key = entry.getKey();
            if (!key.startsWith(HADOOP_CONF_PREFIX)) {
                continue;
            }

            String value = entry.getValue();
            if (value == null || value.isBlank()) {
                continue;
            }

            if (configuration == null) {
                configuration = new Configuration();
            }
            configuration.set(key.substring(HADOOP_CONF_PREFIX.length()), value);
        }
        return configuration;
    }
}
