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
package io.trino.plugin.doris;

import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDorisFeEndpoints
{
    @Test
    void testExplicitHttpsAndEncodedPath()
    {
        DorisConfig config = new DorisConfig().setFenodes("https://fe.example.net:8443");
        URI endpoint = URI.create("https://fe.example.net:8443");
        assertThat(DorisFeEndpoints.getHttpEndpoints(config)).containsExactly(endpoint);
        assertThat(DorisFeEndpoints.queryPlanUri(endpoint, "sales ops/2026", "orders?#daily"))
                .isEqualTo(URI.create("https://fe.example.net:8443/api/sales%20ops%2F2026/orders%3F%23daily/_query_plan"));
        assertThat(DorisFeEndpoints.getHosts(config)).containsExactly("fe.example.net");
    }

    @Test
    void testLegacyAndExplicitHttp()
    {
        DorisConfig config = new DorisConfig().setFenodes("fe1:8030,http://fe2:8030");
        assertThat(DorisFeEndpoints.getHttpEndpoints(config)).containsExactly(URI.create("http://fe1:8030"), URI.create("http://fe2:8030"));
        assertThat(DorisFeEndpoints.getHosts(config)).containsExactly("fe1", "fe2");
    }

    @Test
    void testInvalidEndpoints()
    {
        for (String endpoint : List.of("ftp://fe:21", "https://fe", "fe:0", "fe:65536", "https://user:secret@fe:443", "fe:8030/path", "fe:8030?key=value", "fe:8030#fragment")) {
            assertThatThrownBy(() -> DorisFeEndpoints.getHttpEndpoints(new DorisConfig().setFenodes(endpoint)))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("doris.fenodes")
                    .hasMessageNotContaining("secret");
        }
    }
}
