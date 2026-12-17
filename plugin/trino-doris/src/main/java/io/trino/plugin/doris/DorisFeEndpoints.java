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

import com.google.common.base.Splitter;
import io.trino.spi.TrinoException;

import java.net.URI;
import java.net.URLEncoder;
import java.util.Comparator;
import java.util.List;

import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class DorisFeEndpoints
{
    private static final Splitter FE_NODES_SPLITTER = Splitter.on(',')
            .trimResults()
            .omitEmptyStrings();

    private DorisFeEndpoints() {}

    public static List<URI> getHttpEndpoints(DorisConfig config)
    {
        List<URI> endpoints = config.getFenodes()
                .stream()
                .flatMap(FE_NODES_SPLITTER::splitToStream)
                .map(DorisFeEndpoints::parseEndpoint)
                .sorted(Comparator.naturalOrder())
                .toList();
        if (endpoints.isEmpty()) {
            throw new TrinoException(CONFIGURATION_INVALID, "doris.fenodes must be set for Doris FE access");
        }
        return endpoints;
    }

    private static URI parseEndpoint(String value)
    {
        URI endpoint;
        try {
            endpoint = URI.create(value.contains("://") ? value : "http://" + value);
        }
        catch (IllegalArgumentException _) {
            throw invalidEndpoint();
        }
        if (!("http".equalsIgnoreCase(endpoint.getScheme()) || "https".equalsIgnoreCase(endpoint.getScheme())) ||
                endpoint.getHost() == null || endpoint.getPort() < 1 || endpoint.getPort() > 65535 ||
                endpoint.getRawUserInfo() != null || !endpoint.getRawPath().isEmpty() ||
                endpoint.getRawQuery() != null || endpoint.getRawFragment() != null) {
            throw invalidEndpoint();
        }
        return endpoint;
    }

    private static TrinoException invalidEndpoint()
    {
        return new TrinoException(CONFIGURATION_INVALID, "Invalid doris.fenodes entry. Expected host:port, http://host:port or https://host:port");
    }

    static URI queryPlanUri(URI endpoint, String schema, String table)
    {
        return endpoint.resolve("/api/%s/%s/_query_plan".formatted(encodeSegment(schema), encodeSegment(table)));
    }

    private static String encodeSegment(String value)
    {
        return URLEncoder.encode(value, UTF_8).replace("+", "%20");
    }

    public static List<String> getHosts(DorisConfig config)
    {
        return getHttpEndpoints(config).stream()
                .map(URI::getHost)
                .map(host -> host.startsWith("[") ? host.substring(1, host.length() - 1) : host)
                .distinct()
                .toList();
    }
}
