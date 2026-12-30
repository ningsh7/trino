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

import com.aliyun.odps.Column;
import com.aliyun.odps.type.DecimalTypeInfo;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.type.Type;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Locale.ENGLISH;

public record MaxComputeColumn(String name, int ordinal, Type type, String remoteType, boolean partition)
        implements ColumnHandle
{
    static MaxComputeColumn from(Column column, int ordinal, boolean partition)
    {
        var info = column.getTypeInfo();
        Type type = switch (info.getOdpsType()) {
            case STRING, VARCHAR -> VARCHAR;
            case BIGINT -> BIGINT;
            case INT -> INTEGER;
            case SMALLINT -> SMALLINT;
            case TINYINT -> TINYINT;
            case BOOLEAN -> BOOLEAN;
            case DOUBLE -> DOUBLE;
            case FLOAT -> REAL;
            case DATE -> DATE;
            case DATETIME -> TIMESTAMP_TZ_MILLIS;
            case TIMESTAMP -> TIMESTAMP_TZ_NANOS;
            case BINARY -> VARBINARY;
            case DECIMAL -> {
                DecimalTypeInfo decimal = (DecimalTypeInfo) info;
                if (decimal.getPrecision() > 38 || decimal.getPrecision() <= 0 || decimal.getScale() < 0 || decimal.getScale() > decimal.getPrecision()) {
                    throw unsupported(column);
                }
                yield createDecimalType(decimal.getPrecision(), decimal.getScale());
            }
            default -> throw unsupported(column);
        };
        if (partition && !type.equals(VARCHAR) && !type.equals(INTEGER) && !type.equals(BIGINT)) {
            throw unsupported(column);
        }
        return new MaxComputeColumn(column.getName(), ordinal, type, info.getTypeName(), partition);
    }

    private static TrinoException unsupported(Column column)
    {
        return new TrinoException(NOT_SUPPORTED, "Unsupported MaxCompute column " + column.getName() + " of type " + column.getTypeInfo().getTypeName());
    }

    Object parsePartition(String value)
    {
        if (type.equals(VARCHAR)) {
            return utf8Slice(value);
        }
        return type.equals(INTEGER) ? (long) Integer.parseInt(value) : Long.parseLong(value);
    }

    ColumnMetadata metadata()
    {
        return new ColumnMetadata(name.toLowerCase(ENGLISH), type);
    }
}
