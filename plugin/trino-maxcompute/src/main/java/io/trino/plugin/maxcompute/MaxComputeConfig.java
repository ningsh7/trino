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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDuration;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.net.URI;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;

public class MaxComputeConfig
{
    public enum ReadMode
    {
        RECORD, ARROW
    }

    private String project;
    private URI endpoint;
    private URI tunnelEndpoint;
    private String accessId;
    private String accessKey;
    private String identityLabel;
    private ReadMode readMode = ReadMode.RECORD;
    private boolean partitionedTablesEnabled;
    private long rowsPerSplit = 100_000;
    private int maxPartitionsPerScan = 1000;
    private int maxEnumeratedPartitions = 10_000;
    private int maxSplitsPerScan = 100_000;
    private int maxReadersPerNode = 8;
    private Duration connectTimeout = new Duration(10, SECONDS);
    private Duration readTimeout = new Duration(60, SECONDS);
    private DataSize arrowMemoryPerReader = DataSize.of(128, MEGABYTE);

    @NotBlank
    public String getProject()
    {
        return project;
    }

    @Config("maxcompute.project")
    public MaxComputeConfig setProject(String project)
    {
        this.project = project;
        return this;
    }

    @NotNull
    public URI getEndpoint()
    {
        return endpoint;
    }

    @Config("maxcompute.endpoint")
    public MaxComputeConfig setEndpoint(URI endpoint)
    {
        this.endpoint = endpoint;
        return this;
    }

    public URI getTunnelEndpoint()
    {
        return tunnelEndpoint;
    }

    @Config("maxcompute.tunnel-endpoint")
    public MaxComputeConfig setTunnelEndpoint(URI tunnelEndpoint)
    {
        this.tunnelEndpoint = tunnelEndpoint;
        return this;
    }

    @NotBlank
    public String getAccessId()
    {
        return accessId;
    }

    @Config("maxcompute.access-id")
    @ConfigSecuritySensitive
    public MaxComputeConfig setAccessId(String accessId)
    {
        this.accessId = accessId;
        return this;
    }

    @NotBlank
    public String getAccessKey()
    {
        return accessKey;
    }

    @Config("maxcompute.access-key")
    @ConfigSecuritySensitive
    public MaxComputeConfig setAccessKey(String accessKey)
    {
        this.accessKey = accessKey;
        return this;
    }

    public String getIdentityLabel()
    {
        return identityLabel;
    }

    @Config("maxcompute.identity-label")
    public MaxComputeConfig setIdentityLabel(String identityLabel)
    {
        this.identityLabel = identityLabel;
        return this;
    }

    @NotNull
    public ReadMode getReadMode()
    {
        return readMode;
    }

    @Config("maxcompute.read-mode")
    public MaxComputeConfig setReadMode(ReadMode readMode)
    {
        this.readMode = readMode;
        return this;
    }

    public boolean isPartitionedTablesEnabled()
    {
        return partitionedTablesEnabled;
    }

    @Config("maxcompute.partitioned-tables-enabled")
    public MaxComputeConfig setPartitionedTablesEnabled(boolean partitionedTablesEnabled)
    {
        this.partitionedTablesEnabled = partitionedTablesEnabled;
        return this;
    }

    @Min(1)
    public long getRowsPerSplit()
    {
        return rowsPerSplit;
    }

    @Config("maxcompute.rows-per-split")
    public MaxComputeConfig setRowsPerSplit(long rowsPerSplit)
    {
        this.rowsPerSplit = rowsPerSplit;
        return this;
    }

    @Min(1)
    public int getMaxPartitionsPerScan()
    {
        return maxPartitionsPerScan;
    }

    @Config("maxcompute.max-partitions-per-scan")
    public MaxComputeConfig setMaxPartitionsPerScan(int maxPartitionsPerScan)
    {
        this.maxPartitionsPerScan = maxPartitionsPerScan;
        return this;
    }

    @Min(1)
    public int getMaxEnumeratedPartitions()
    {
        return maxEnumeratedPartitions;
    }

    @Config("maxcompute.max-enumerated-partitions")
    public MaxComputeConfig setMaxEnumeratedPartitions(int maxEnumeratedPartitions)
    {
        this.maxEnumeratedPartitions = maxEnumeratedPartitions;
        return this;
    }

    @Min(1)
    public int getMaxSplitsPerScan()
    {
        return maxSplitsPerScan;
    }

    @Config("maxcompute.max-splits-per-scan")
    public MaxComputeConfig setMaxSplitsPerScan(int maxSplitsPerScan)
    {
        this.maxSplitsPerScan = maxSplitsPerScan;
        return this;
    }

    @Min(1)
    @Max(1024)
    public int getMaxReadersPerNode()
    {
        return maxReadersPerNode;
    }

    @Config("maxcompute.max-readers-per-node")
    public MaxComputeConfig setMaxReadersPerNode(int maxReadersPerNode)
    {
        this.maxReadersPerNode = maxReadersPerNode;
        return this;
    }

    @MinDuration("1s")
    @MaxDuration("300s")
    @NotNull
    public Duration getConnectTimeout()
    {
        return connectTimeout;
    }

    @Config("maxcompute.connect-timeout")
    public MaxComputeConfig setConnectTimeout(Duration connectTimeout)
    {
        this.connectTimeout = connectTimeout;
        return this;
    }

    @MinDuration("1s")
    @MaxDuration("300s")
    @NotNull
    public Duration getReadTimeout()
    {
        return readTimeout;
    }

    @Config("maxcompute.read-timeout")
    public MaxComputeConfig setReadTimeout(Duration readTimeout)
    {
        this.readTimeout = readTimeout;
        return this;
    }

    @MinDataSize("1MB")
    @NotNull
    public DataSize getArrowMemoryPerReader()
    {
        return arrowMemoryPerReader;
    }

    @Config("maxcompute.arrow-memory-per-reader")
    public MaxComputeConfig setArrowMemoryPerReader(DataSize arrowMemoryPerReader)
    {
        this.arrowMemoryPerReader = arrowMemoryPerReader;
        return this;
    }

    @AssertTrue(message = "Invalid MaxCompute endpoint")
    public boolean isEndpointValid()
    {
        return valid(endpoint) && (tunnelEndpoint == null || valid(tunnelEndpoint));
    }

    private static boolean valid(URI uri)
    {
        return uri != null && uri.getHost() != null && uri.getUserInfo() == null &&
                uri.getFragment() == null && uri.getQuery() == null &&
                ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()));
    }

    @AssertTrue(message = "Enumeration limit must cover the matched partition limit")
    public boolean isPartitionLimitValid()
    {
        return maxEnumeratedPartitions >= maxPartitionsPerScan;
    }
}
