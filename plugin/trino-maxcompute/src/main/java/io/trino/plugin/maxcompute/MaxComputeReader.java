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
import com.aliyun.odps.data.ArrowRecordReader;
import com.aliyun.odps.data.Binary;
import com.aliyun.odps.data.Record;
import com.aliyun.odps.data.Varchar;
import com.aliyun.odps.tunnel.io.TunnelRecordReader;
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_INVALID_DATA;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_INVALID_SESSION;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochSecondsAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static java.math.RoundingMode.UNNECESSARY;

final class MaxComputeReader
        implements AutoCloseable
{
    private final MaxComputeTable table;
    private final MaxComputeSplit split;
    private final List<MaxComputeColumn> output;
    private final List<MaxComputeColumn> physical;
    private final int[] indices;
    private final Object[] constants;

    private BufferAllocator allocator;
    private ArrowRecordReader arrow;
    private TunnelRecordReader records;
    private VectorSchemaRoot batch;
    private int position;
    private long decoded;
    private boolean eof;

    MaxComputeReader(MaxComputeTable table, MaxComputeSplit split, List<MaxComputeColumn> output)
    {
        this.table = table;
        this.split = split;
        this.output = output;
        if (!table.name().equals(split.table()) || !table.project().equals(split.project()) || !table.schemaHash().equals(split.schemaHash()) ||
                table.keys().size() != split.partition().size() || !table.columns().containsAll(output)) {
            throw new TrinoException(MAXCOMPUTE_INVALID_SESSION, "Split does not match MaxCompute table");
        }

        // Even count(*) and partition-only scans read an anchor column to validate actual rows.
        var projected = output.stream().filter(column -> !column.partition()).distinct().sorted(Comparator.comparingInt(MaxComputeColumn::ordinal)).toList();
        physical = projected.isEmpty() ? List.of(table.columns().stream().filter(column -> !column.partition()).findFirst()
                                                 .orElseThrow(() -> new TrinoException(MAXCOMPUTE_INVALID_DATA, "Missing data column"))) : projected;
        indices = new int[output.size()];
        constants = new Object[output.size()];
        for (int i = 0; i < output.size(); i++) {
            MaxComputeColumn column = output.get(i);
            indices[i] = physical.indexOf(column);
            if (column.partition()) {
                constants[i] = column.parsePartition(split.partition().get(table.keys().indexOf(column)));
            }
        }
    }

    void open(MaxComputeClient client, Optional<BufferAllocator> root, long limit)
            throws Exception
    {
        var session = client.download(table, split.partition(), Optional.of(split.downloadId()));
        if (session.getRecordCount() != split.totalRows()) {
            throw new TrinoException(MAXCOMPUTE_INVALID_SESSION, "MaxCompute record count changed");
        }
        List<Column> columns = physical.stream().map(column -> session.getSchema().getColumn(column.name())).toList();
        if (root.isPresent()) {
            allocator = root.get().newChildAllocator("maxcompute-reader", 0, limit);
            arrow = session.openArrowRecordReader(split.start(), split.count(), columns, allocator);
        }
        else {
            records = session.openRecordReader(split.start(), split.count(), false, columns);
        }
    }

    Page next()
            throws IOException
    {
        PageBuilder page = new PageBuilder(output.stream().map(MaxComputeColumn::type).toList());
        while (!page.isFull() && page.getPositionCount() < 8192) {
            Record record = records == null ? null : records.read();
            if (records == null ? !advanceArrow() : record == null) {
                if (decoded != split.count()) {
                    throw new TrinoException(MAXCOMPUTE_INVALID_DATA, "MaxCompute returned too few rows");
                }
                eof = true;
                break;
            }
            if (++decoded > split.count()) {
                throw new TrinoException(MAXCOMPUTE_INVALID_DATA, "MaxCompute returned too many rows");
            }
            if (record != null && decoded == 1) {
                Column[] fields = record.getColumns();
                checkColumns(fields.length, index -> fields[index].getName());
            }
            page.declarePosition();
            for (int i = 0; i < indices.length; i++) {
                int index = indices[i];
                Object value = constants[i];
                if (index >= 0) {
                    value = record == null ? arrowValue(index) : record.get(index);
                }
                write(output.get(i).type(), page.getBlockBuilder(i), value);
            }
            position++;
        }
        return page.isEmpty() ? null : page.build();
    }

    private void checkColumns(int size, java.util.function.IntFunction<String> name)
    {
        if (size != physical.size()) {
            throw new TrinoException(MAXCOMPUTE_INVALID_DATA, "MaxCompute projection width changed");
        }
        for (int i = 0; i < size; i++) {
            if (!physical.get(i).name().equals(name.apply(i))) {
                throw new TrinoException(MAXCOMPUTE_INVALID_DATA, "MaxCompute projection order changed");
            }
        }
    }

    private boolean advanceArrow()
            throws IOException
    {
        while (batch == null || position == batch.getRowCount()) {
            if (batch != null) {
                batch.close();
                batch = null;
            }
            batch = arrow.read();
            if (batch == null) {
                return false;
            }
            checkColumns(batch.getFieldVectors().size(), index -> batch.getVector(index).getName());
            position = 0;
        }
        return true;
    }

    private Object arrowValue(int index)
    {
        var vector = batch.getVector(index);
        if (vector.isNull(position)) {
            return null;
        }
        return switch (vector) {
            case DateDayVector days -> days.get(position);
            case DateMilliVector millis -> millis.get(position);
            case TimeStampNanoVector nanos -> Instant.ofEpochSecond(0, nanos.get(position));
            case VarCharVector text -> text.get(position);
            default -> vector.getObject(position);
        };
    }

    static void write(Type type, BlockBuilder block, Object value)
    {
        if (value == null) {
            block.appendNull();
        }
        else if (type.equals(VARCHAR)) {
            Slice slice = switch (value) {
                case byte[] bytes -> wrappedBuffer(bytes);
                case Slice data -> data;
                case Varchar text -> utf8Slice(text.getValue());
                default -> utf8Slice((String) value);
            };
            type.writeSlice(block, slice);
        }
        else if (type.equals(VARBINARY)) {
            type.writeSlice(block, wrappedBuffer(value instanceof Binary binary ? binary.data() : (byte[]) value));
        }
        else if (type.equals(BOOLEAN)) {
            type.writeBoolean(block, (boolean) value);
        }
        else if (type.equals(DOUBLE)) {
            type.writeDouble(block, (double) value);
        }
        else if (type.equals(REAL)) {
            type.writeLong(block, Float.floatToRawIntBits((float) value));
        }
        else if (type instanceof DecimalType decimal) {
            BigDecimal number = ((BigDecimal) value).setScale(decimal.getScale(), UNNECESSARY);
            if (number.precision() > decimal.getPrecision()) {
                throw new TrinoException(MAXCOMPUTE_INVALID_DATA, "MaxCompute decimal overflow");
            }
            if (decimal.isShort()) {
                type.writeLong(block, number.unscaledValue().longValueExact());
            }
            else {
                type.writeObject(block, Int128.valueOf(number.unscaledValue()));
            }
        }
        else if (type.equals(DATE)) {
            long days = switch (value) {
                case LocalDate date -> date.toEpochDay();
                case java.sql.Date date -> date.toLocalDate().toEpochDay();
                default -> ((Number) value).longValue();
            };
            type.writeLong(block, toIntExact(days));
        }
        else if (type.equals(TIMESTAMP_TZ_NANOS)) {
            Instant instant = value instanceof java.sql.Timestamp timestamp ? timestamp.toInstant() : (Instant) value;
            type.writeObject(block, fromEpochSecondsAndFraction(instant.getEpochSecond(), (long) instant.getNano() * PICOSECONDS_PER_NANOSECOND, UTC_KEY));
        }
        else if (type.equals(TIMESTAMP_TZ_MILLIS)) {
            long millis = switch (value) {
                case java.util.Date date -> date.getTime();
                case ZonedDateTime date -> date.toInstant().toEpochMilli();
                default -> (long) value;
            };
            type.writeLong(block, packDateTimeWithZone(millis, UTC_KEY));
        }
        else {
            type.writeLong(block, ((Number) value).longValue());
        }
    }

    boolean isFinished()
    {
        return eof;
    }

    long bytes()
    {
        return arrow == null ? records.getTotalBytes() : arrow.bytesRead();
    }

    @Override
    public void close()
            throws IOException
    {
        try (BufferAllocator ignoredAllocator = allocator;
                ArrowRecordReader ignoredArrow = arrow;
                TunnelRecordReader ignoredRecords = records;
                VectorSchemaRoot ignoredBatch = batch) {
            // Close the current batch before its reader and allocator, even on partial initialization.
        }
    }
}
