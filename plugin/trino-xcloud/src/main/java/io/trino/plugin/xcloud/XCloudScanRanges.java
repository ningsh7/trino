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
package io.trino.plugin.xcloud;

import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcSplit;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.RemoteTableName;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;

record XCloudScanRanges(String schema, String table, String column, List<String> boundaries)
{
    private static final Pattern SPEC = Pattern.compile("([A-Za-z_][A-Za-z_0-9]*)\\.([A-Za-z_][A-Za-z_0-9]*)\\.([A-Za-z_][A-Za-z_0-9]*):([0-9]+(?:,[0-9]+)*)");

    static XCloudScanRanges parse(String value)
    {
        Matcher matcher = SPEC.matcher(value);
        checkArgument(matcher.matches(), "xcloud.parallel-scan-ranges expects REMOTE_SCHEMA.TABLE.COLUMN:cut1,cut2 with digit-only VARCHAR boundaries");
        List<String> cuts = List.of(matcher.group(4).split(","));
        checkArgument(cuts.size() < 32, "At most 32 parallel scan ranges are supported");
        for (int i = 1; i < cuts.size(); i++) {
            checkArgument(cuts.get(i).length() == cuts.getFirst().length() && cuts.get(i - 1).compareTo(cuts.get(i)) < 0,
                    "Parallel scan boundaries must have equal length and be strictly increasing");
        }
        return new XCloudScanRanges(matcher.group(1), matcher.group(2), matcher.group(3), cuts);
    }

    boolean matches(JdbcTableHandle handle, Supplier<List<JdbcColumnHandle>> allColumns)
    {
        // A remote aggregate is already a query relation. Applying LIMIT or TopN per split
        // would invalidate the connector's global cardinality guarantee.
        if (!handle.isNamedRelation() || handle.getLimit().isPresent() || handle.getSortOrder().isPresent()) {
            return false;
        }
        RemoteTableName remote = handle.getRequiredNamedRelation().getRemoteTableName();
        return remote.getSchemaName().equals(Optional.of(schema)) && remote.getTableName().equals(table) &&
                handle.getColumns().orElseGet(allColumns).stream()
                        .anyMatch(key -> key.getColumnName().equals(column) && key.getJdbcTypeHandle().jdbcTypeName()
                                .map(name -> Set.of("VARCHAR", "VARCHAR2", "STRING").contains(name.toUpperCase(Locale.ROOT))).orElse(false));
    }

    List<JdbcSplit> splits()
    {
        // Identifiers and cut literals have been validated by SPEC. All comparisons run
        // on XCloud, so adjacent ranges use the same remote comparison semantics.
        String key = "\"" + column + "\"";
        List<JdbcSplit> splits = new ArrayList<>();
        String lower = null;
        for (String cut : boundaries) {
            String upper = key + " < '" + cut + "'";
            String predicate = lower == null ? key + " IS NULL OR " + upper : lower + " AND " + upper;
            splits.add(new JdbcSplit(Optional.of(predicate)));
            lower = key + " >= '" + cut + "'";
        }
        splits.add(new JdbcSplit(Optional.of(lower)));
        return List.copyOf(splits);
    }
}
