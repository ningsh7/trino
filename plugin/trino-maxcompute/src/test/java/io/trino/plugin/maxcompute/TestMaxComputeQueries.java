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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.testing.DistributedQueryRunner;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestMaxComputeQueries
{
    // ODPS 0.51.5 single-row frames for a nanosecond instant, one nanosecond before the epoch, and NULL.
    private static final List<String> RECORD_TIMESTAMPS = List.of(
            "CrKP77INqrTedYDA/3/nnqH4C/D//38C+P//f8Hey7kN",
            "CgH+p9a5B4DA/3+E8uDKA/D//38C+P//f9HskNEC",
            "gMD/fwDw//9/Avj//3/Hl53DBA==");
    private static final List<String> ARROW_TIMESTAMPS = List.of(
            "AAEAAP////+IAAAAFAAAAAAAAAAMABYADgAVABAABAAMAAAAEAAAAAAAAAAAAAQAEAAAAAADCgAYAAwACAAEAAoAAAAUAAAAOAAAAAEAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAAAAAABAAAAAQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAFQevULBh9BhV90js",
            "AAEAAP////+IAAAAFAAAAAAAAAAMABYADgAVABAABAAMAAAAEAAAAAAAAAAAAAQAEAAAAAADCgAYAAwACAAEAAoAAAAUAAAAOAAAAAEAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAAAAAABAAAAAQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAA///////////Y3Ox6",
            "AAEAAP////+IAAAAFAAAAAAAAAAMABYADgAVABAABAAMAAAAEAAAAAAAAAAAAAQAEAAAAAADCgAYAAwACAAEAAoAAAAUAAAAOAAAAAEAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAAAAAAAABAAAAAQAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABU0NpH");

    private final ConcurrentLinkedQueue<String> requests = new ConcurrentLinkedQueue<>();

    @Test
    void testDistributedRead()
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var runner = DistributedQueryRunner.builder(testSessionBuilder().build()).setWorkerCount(2).build()) {
            runner.installPlugin(new MaxComputePlugin());
            for (String mode : List.of("record", "arrow")) {
                runner.createCatalog("mc_" + mode, "maxcompute", Map.of(
                        "maxcompute.project", "testdb",
                        "maxcompute.endpoint", endpoint + "/api",
                        "maxcompute.tunnel-endpoint", endpoint,
                        "maxcompute.access-id", "test",
                        "maxcompute.access-key", "test-secret",
                        "maxcompute.rows-per-split", "1",
                        "maxcompute.partitioned-tables-enabled", "true",
                        "maxcompute.read-mode", mode.toUpperCase(java.util.Locale.ENGLISH),
                        "maxcompute.identity-label", "reader",
                        "remote-operation-audit.enabled", "true"));
                String table = "mc_" + mode + ".default.users";
                requests.clear();
                assertThat(runner.execute("SELECT email FROM " + table + " ORDER BY email").getOnlyColumnAsSet())
                        .containsExactlyInAnyOrder("test_0", "test_1");
                assertThat(requests.stream().filter(request -> request.startsWith("POST")).count()).isEqualTo(1);
                assertThat(requests).noneMatch(request -> request.contains("default") || request.contains("storage/v1"));
                assertThat(requests.stream().filter(request -> request.contains("rowrange")).toList()).hasSize(2)
                        .allMatch(request -> request.contains("downloadid=stub") && request.contains("columns=email"));
                assertThat(runner.execute("SELECT count(*) FROM " + table).getOnlyValue()).isEqualTo(2L);
                requests.clear();
                String partitioned = "mc_" + mode + ".default.events";
                assertThat(runner.execute("SELECT ds FROM " + partitioned + " WHERE ds = 'a' AND email = 'test_1'").getOnlyValue()).isEqualTo("a");
                assertThat(requests.stream().filter(request -> request.startsWith("POST")).toList()).hasSize(1)
                        .allMatch(request -> request.contains("partition=ds=a"));
                requests.clear();
                assertThat(runner.execute("SELECT count(*) FROM " + partitioned + " WHERE ds = 'absent'").getOnlyValue()).isEqualTo(0L);
                assertThat(requests).noneMatch(request -> request.startsWith("POST"));

                String health = "mc_" + mode + ".default.mc_health_check_temp";
                assertThat(runner.execute("SELECT CAST(check_time AS varchar) FROM (SELECT * FROM " + health + ")").getOnlyColumnAsSet())
                        .containsExactlyInAnyOrder("2026-12-25 03:32:41.123456789 UTC", "1969-12-31 23:59:59.999999999 UTC", null);
                assertThat(runner.execute("SELECT count(*) FROM " + health + " WHERE check_time AT TIME ZONE 'Asia/Shanghai' = TIMESTAMP '2026-12-25 11:32:41.123456789 Asia/Shanghai'").getOnlyValue()).isEqualTo(1L);
            }
        }
        finally {
            server.stop(0);
        }
    }

    private void handle(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            var uri = exchange.getRequestURI();
            String query = String.valueOf(uri.getQuery());
            requests.add(exchange.getRequestMethod() + " " + uri.getPath() + "?" + query);
            byte[] body;
            if (uri.getPath().endsWith("/mc_health_check_temp")) {
                if (uri.getPath().startsWith("/api/")) {
                    body =
                            """
                            <Table><Name>mc_health_check_temp</Name><Project>testdb</Project><Type>MANAGED_TABLE</Type>
                            <Schema>{"columns":[{"name":"check_time","type":"timestamp"}],"partitionKeys":[]}</Schema></Table>
                            """.getBytes(UTF_8);
                }
                else if (query.contains("rowrange")) {
                    int index = query.contains("(0,1)") ? 0 : (query.contains("(1,1)") ? 1 : 2);
                    body = Base64.getDecoder().decode((query.contains("arrow") ? ARROW_TIMESTAMPS : RECORD_TIMESTAMPS).get(index));
                }
                else {
                    body =
                            """
                            {"DownloadID":"stub","Status":"NORMAL","RecordCount":3,"Schema":{"columns":[{"name":"check_time","type":"timestamp"}]}}
                            """.getBytes(UTF_8);
                }
            }
            else if (query.contains("partitions")) {
                body =
                        """
                        <Partitions><Partition><Column Name="ds" Value="a"/></Partition>
                        <Partition><Column Name="ds" Value="b"/></Partition><Marker></Marker></Partitions>
                        """.getBytes(UTF_8);
            }
            else if (uri.getPath().startsWith("/api/") && uri.getPath().endsWith("/events")) {
                body =
                        """
                        <Table><Name>events</Name><Project>testdb</Project><Type>MANAGED_TABLE</Type>
                        <Schema>{"columns":[{"name":"email","type":"string"}],"partitionKeys":[{"name":"ds","type":"string"}]}</Schema></Table>
                        """.getBytes(UTF_8);
            }
            else if (uri.getPath().startsWith("/api/")) {
                body =
                        """
                        <Table><Name>users</Name><Project>testdb</Project><Type>MANAGED_TABLE</Type>
                        <Schema>{"columns":[{"name":"email","type":"string"}],"partitionKeys":[]}</Schema></Table>
                        """.getBytes(UTF_8);
            }
            else if (query.contains("rowrange")) {
                // Single-row frames generated by the ODPS 0.51.5 protobuf and Arrow writers.
                boolean first = query.contains("(0,1)");
                String frame;
                if (query.contains("arrow")) {
                    frame = first ?
                            "AAEAAP////+YAAAAFAAAAAAAAAAMABYADgAVABAABAAMAAAAGAAAAAAAAAAAAAQAEAAAAAADCgAYAAwACAAEAAoAAAAUAAAASAAAAAEAAAAAAAAAAAAAAAMAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAABAAAAAAAAAABgAAAAAAAAAAAAAAAQAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAGAAAAdGVzdF8wAABMmse5" :
                            "AAEAAP////+YAAAAFAAAAAAAAAAMABYADgAVABAABAAMAAAAGAAAAAAAAAAAAAQAEAAAAAADCgAYAAwACAAEAAoAAAAUAAAASAAAAAEAAAAAAAAAAAAAAAMAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAABAAAAAAAAAABgAAAAAAAAAAAAAAAQAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAGAAAAdGVzdF8xAADp21XH";
                }
                else {
                    frame = first ? "CgZ0ZXN0XzCAwP9/+NX9b/D//38C+P//f5rIwaUD" : "CgZ0ZXN0XzGAwP9/+9PT/A/w//9/Avj//3+2l4Rl";
                }
                body = Base64.getDecoder().decode(frame);
            }
            else {
                body =
                        """
                        {"DownloadID":"stub","Status":"NORMAL","RecordCount":2,"Schema":{"columns":[{"name":"email","type":"string"}]}}
                        """.getBytes(UTF_8);
            }
            exchange.getResponseHeaders().set("x-odps-request-id", "fixture");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
        }
    }
}
