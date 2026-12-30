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

import com.aliyun.odps.OdpsException;
import io.trino.plugin.base.audit.RemoteOperationAuditConfig;
import io.trino.plugin.base.audit.RemoteOperationAuditEvent;
import io.trino.plugin.base.audit.RemoteOperationAuditStats;
import io.trino.plugin.base.audit.RemoteOperationAuditor;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.maxcompute.MaxComputeSplitSource.matches;
import static io.trino.plugin.maxcompute.MaxComputeSplitSource.splitCount;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestMaxCompute
{
    private static final MaxComputeColumn ID = new MaxComputeColumn("id", 0, BIGINT, "bigint", false);
    private static final MaxComputeColumn DS = new MaxComputeColumn("ds", 1, VARCHAR, "string", true);
    private static final MaxComputeTable TABLE = new MaxComputeTable("testdb", "users", List.of(ID, DS), "schema", TupleDomain.all());

    @Test
    void testBootstrap()
    {
        var factory = new MaxComputePlugin().getConnectorFactories().iterator().next();
        assertThat(factory.getName()).isEqualTo("maxcompute");
        var properties = Map.of(
                "maxcompute.endpoint", "http://127.0.0.1:1/api",
                "maxcompute.project", "testdb",
                "maxcompute.access-id", "id",
                "maxcompute.access-key", "secret");
        factory.create("test", properties, new TestingConnectorContext()).shutdown();
        assertThat(new MaxComputeConfig().setEndpoint(URI.create("https://user:pass@example.test")).isEndpointValid()).isFalse();
        assertThat(new MaxComputeConfig().setRowsPerSplit(1).getReadMode()).isEqualTo(MaxComputeConfig.ReadMode.RECORD);
    }

    @Test
    void testRangeBoundaries()
    {
        assertThat(splitCount(0, 10)).isZero();
        assertThat(splitCount(10, 10)).isOne();
        assertThat(splitCount(11, 10)).isEqualTo(2);
        assertThat(splitCount(Long.MAX_VALUE, Long.MAX_VALUE - 1)).isEqualTo(2);
        assertThat(splitCount(Long.MAX_VALUE, 1)).isEqualTo(Long.MAX_VALUE);
        var split = new MaxComputeSplit("project", "table", List.of("private"), "session-id", 10, 8, 2, "hash", UUID.randomUUID());
        assertThat(split.toString()).doesNotContain("private", "session-id");
        assertThat(split.getRetainedSizeInBytes()).isPositive();
        assertThatThrownBy(() -> new MaxComputeSplit("project", "table", List.of(), "id", Long.MAX_VALUE, 1, Long.MAX_VALUE, "hash", UUID.randomUUID()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testPruningKeepsResiduals()
    {
        var client = new MaxComputeClient(new MaxComputeConfig(), RemoteOperationAuditor.noop());
        var metadata = new MaxComputeMetadata(client, new MaxComputeConfig());
        var domain = TupleDomain.<ColumnHandle>withColumnDomains(Map.of(
                ID, Domain.singleValue(BIGINT, 1L),
                DS, Domain.singleValue(VARCHAR, utf8Slice("20261217"))));
        var result = metadata.applyFilter(SESSION, TABLE, new Constraint(domain)).orElseThrow();
        var filtered = (MaxComputeTable) result.getHandle();
        assertThat(result.getRemainingFilter()).isEqualTo(domain);
        assertThat(metadata.applyFilter(SESSION, filtered, new Constraint(domain))).isEmpty();
        assertThat(matches(TABLE.keys(), List.of("20261217"), filtered.domain())).isTrue();
        assertThat(matches(TABLE.keys(), List.of("20261218"), filtered.domain())).isFalse();
        assertThat(matches(TABLE.keys(), List.of("20261217"), TupleDomain.none())).isFalse();
        assertThat(matches(TABLE.keys(), List.of("20261217"), TupleDomain.all())).isTrue();
    }

    @Test
    void testAuditAndErrorRedaction()
    {
        var events = new ArrayList<RemoteOperationAuditEvent>();
        var auditor = new RemoteOperationAuditor(
                new RemoteOperationAuditConfig().setEnabled(true),
                events::add,
                new RemoteOperationAuditStats(),
                "mc",
                "maxcompute",
                "worker");
        var config = new MaxComputeConfig().setProject("testdb").setIdentityLabel("reader").setTunnelEndpoint(URI.create("http://localhost"));
        var client = new MaxComputeClient(config, auditor);
        var error = new OdpsException("AccessDenied", "sensitive-response");
        error.setStatus(403);
        error.setRequestId("req-1");
        for (String user : List.of("alice", "bob")) {
            var session = TestingConnectorSession.builder().setIdentity(ConnectorIdentity.ofUser(user)).build();
            var scope = client.tunnel(session, TABLE, UUID.randomUUID(), true);
            scope.failed(error);
            scope.succeeded();
        }
        assertThat(events).extracting(RemoteOperationAuditEvent::trinoUser).containsExactly("alice", "bob");
        assertThat(events).allMatch(event -> "reader".equals(event.executionUser()) && event.result() == RemoteOperationAuditEvent.Result.FAILURE);
        assertThat(events.toString()).doesNotContain("sensitive-response");
        var failure = MaxComputeClient.failure("restore", new RuntimeException(error));
        assertThat(failure.getMessage()).contains("403", "req-1", "AccessDenied").doesNotContain("sensitive-response");
        assertThat(failure.getCause()).isNull();
    }

    @Test
    void testDecimalsAndNull()
    {
        var type = createDecimalType(10, 2);
        var builder = type.createBlockBuilder(null, 2);
        MaxComputeReader.write(type, builder, null);
        MaxComputeReader.write(type, builder, new BigDecimal("-12.34"));
        var block = builder.build();
        assertThat(block.isNull(0)).isTrue();
        assertThat(type.getLong(block, 1)).isEqualTo(-1234L);
        assertThatThrownBy(() -> MaxComputeReader.write(type, builder, new BigDecimal("99999999999.32"))).isInstanceOf(TrinoException.class);
        assertThatThrownBy(() -> MaxComputeReader.write(type, builder, new BigDecimal("1.234"))).isInstanceOf(ArithmeticException.class);
    }
}
