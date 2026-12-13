"""Row-level validation, quarantine and dimension-cleaning helpers."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .schema import TABLE_COLUMNS
from storage.hadoop import join_uri


def reason_array(reasons: list[Any]) -> Any:
    return F.filter(F.array(*reasons), lambda item: item.isNotNull())


def with_reasons(frame: DataFrame, reasons: list[tuple[str, Any]]) -> DataFrame:
    return frame.withColumn(
        "_reason_codes",
        reason_array([F.when(condition, F.lit(code)) for code, condition in reasons]),
    )


def write_partitioned_result(
    frame: DataFrame, output_dir: str, table: str, disposition: str
) -> int:
    selected = frame.select(
        *TABLE_COLUMNS[table], F.col("_reason_codes").alias("reason_codes")
    ).withColumn("disposition", F.lit(disposition))
    count = selected.count()
    if count:
        selected.write.mode("append").parquet(join_uri(output_dir, "quarantine", table))
    return count


def clean_dimension(
    frame: DataFrame,
    table: str,
    key: str,
    reasons: list[tuple[str, Any]],
    output_dir: str,
) -> tuple[DataFrame, dict[str, int]]:
    row_window = Window.partitionBy(key)
    staged = with_reasons(frame, reasons).withColumn(
        "_key_count", F.count(F.lit(1)).over(row_window)
    )
    staged = staged.withColumn(
        "_reason_codes",
        F.concat(
            F.col("_reason_codes"),
            F.when(F.col("_key_count") > 1, F.array(F.lit("DUPLICATE_PRIMARY_KEY")))
             .otherwise(F.array().cast("array<string>")),
        ),
    )
    bad = staged.filter(F.size("_reason_codes") > 0)
    duplicate_only = bad.filter(
        (F.size("_reason_codes") == 1)
        & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
    )
    error_rows_frame = bad.filter(~(
        (F.size("_reason_codes") == 1)
        & F.array_contains(F.col("_reason_codes"), "DUPLICATE_PRIMARY_KEY")
    ))
    good = staged.filter(F.size("_reason_codes") == 0).select(*TABLE_COLUMNS[table])
    error_rows = write_partitioned_result(error_rows_frame, output_dir, table, "ERROR")
    duplicate_rows = write_partitioned_result(duplicate_only, output_dir, table, "DUPLICATE")
    clean_count = good.count()
    good.write.mode("overwrite").parquet(join_uri(output_dir, "clean", table))
    input_rows = frame.count()
    return good, {
        "input_rows": input_rows, "valid_rows": clean_count,
        "error_rows": error_rows, "duplicate_rows": duplicate_rows,
        "accounted_rows": clean_count + error_rows + duplicate_rows,
        "accounting_matches": input_rows == clean_count + error_rows + duplicate_rows,
    }
