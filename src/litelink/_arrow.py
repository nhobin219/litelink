"""Arrow schema restoration shared by reads and compaction (SPEC §6, §7).

Collection validity is part of the acknowledged value, including under other
collections. Restore types without changing that value or weakening I17.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.compute as pc


def _cast_to(reader: pa.RecordBatchReader, schema: pa.Schema) -> pa.RecordBatchReader:
    """Cast batches to declared types at the DuckDB and Parquet edges.

    DuckDB has one string type and one blob type and returns the 32-bit-offset
    Arrow forms for both, so a column declared `large_binary` would otherwise
    come back as `binary`: a silent contradiction of what the caller asked for.

    Lazy, so a streaming read stays streaming. Widening scalar offsets shares
    the data buffer, measured at 0.03 ms for 50,000 rows over 21 MB. Nested
    casts filter present parents and restore nulls within each batch, so Arrow
    does not enforce a child's required constraint under an absent parent.

    A projection selects a subset of columns, so the target is narrowed to
    whatever the query actually returned.
    """
    target = pa.schema(
        [
            schema.field(name) if name in schema.names else reader.schema.field(name)
            for name in reader.schema.names
        ]
    )
    if target.equals(reader.schema):
        return reader

    return pa.RecordBatchReader.from_batches(
        target,
        (
            pa.RecordBatch.from_arrays(
                [
                    _cast_column(column, field)
                    for column, field in zip(batch, target, strict=True)
                ],
                schema=target,
            )
            for batch in reader
        ),
    )


def _cast_column(array: pa.Array, field: pa.Field) -> pa.Array:
    """Restore declared nested types, checking required values where visible."""
    if not field.nullable and array.null_count:
        msg = f"Casting field {field.name!r} with null values to non-nullable"
        raise ValueError(msg)

    target = field.type
    if array.type == target:
        return array

    if not (
        (pa.types.is_struct(target) and pa.types.is_struct(array.type))
        or (
            (pa.types.is_list(target) or pa.types.is_large_list(target))
            and (pa.types.is_list(array.type) or pa.types.is_large_list(array.type))
        )
        or (pa.types.is_map(target) and pa.types.is_map(array.type))
    ):
        return array.cast(target)

    # Arrow's struct cast checks required children even under null parents
    # (https://github.com/apache/arrow/issues/50515). Cast only present parents,
    # then take with null indices to restore their validity. I17 constrains a
    # child only when its parent exists; weakening the declared schema would
    # lose that constraint. Filtering collections also drops invisible values.
    valid = array.is_valid()
    # A collection slice can still expose values outside its offset span.
    # Filtering also normalizes offsets and drops those invisible children,
    # whose required fields are not constrained by any present parent (I17).
    present = (
        array.filter(valid)
        if array.null_count or not pa.types.is_struct(target)
        else array
    )
    if pa.types.is_struct(target):
        result = pa.StructArray.from_arrays(
            [
                _cast_column(
                    present.field(child.name)
                    if child.name in present.type.names
                    else pa.nulls(len(present), type=child.type),
                    child,
                )
                for child in target
            ],
            fields=list(target),
        )
    elif pa.types.is_list(target) or pa.types.is_large_list(target):
        factory = pa.LargeListArray if pa.types.is_large_list(target) else pa.ListArray
        result = factory.from_arrays(
            present.offsets,
            _cast_column(present.values, target.value_field),
            type=target,
        )
    else:
        result = pa.MapArray.from_arrays(
            present.offsets,
            _cast_column(present.keys, target.key_field),
            _cast_column(present.items, target.item_field),
            type=target,
        )

    if array.null_count:
        indices = pc.if_else(
            valid, pc.subtract(pc.cumulative_sum(valid.cast(pa.int64())), 1), None
        )
        return pc.take(result, indices)

    return result


def _absent(type_: pa.DataType, rows: int) -> pa.Array:
    """`rows` nulls of `type_`, for a column a file predates (SPEC §9).

    `pa.nulls` leaves required children null under the null parent, and the
    Parquet writer refuses those whatever the parent's validity. Built from a
    Python null instead, the children hold placeholder values, which the
    writer accepts; taking that one value repeats it without a per-row
    conversion. Verified on Arrow 21.0.0, 25.0.1 and 26.0.1, including nested
    required structs, maps, timestamps and decimals.
    """
    return pa.array([None], type=type_).take(pa.repeat(pa.scalar(0, pa.int64()), rows))
