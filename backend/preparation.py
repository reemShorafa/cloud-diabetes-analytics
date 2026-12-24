
from functools import reduce
from operator import or_

from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, FloatType, MapType, NumericType, StringType,
    StructType,
)


def column(name):
    # A CSV header can contain dots, spaces or literal backticks.
    return F.col("`" + name.replace("`", "``") + "`")


def numeric_columns(df):
    return [f.name for f in df.schema if isinstance(f.dataType, NumericType)]


def load_dataset(spark, source):
    reader = spark.read.option("mode", "FAILFAST")
    if "schema" in source:
        reader = reader.schema(StructType.fromJson(source["schema"]))
    paths = source["paths"]
    if source["format"] == "csv":
        df = reader.csv(paths, header=True, inferSchema="schema" not in source,
                        multiLine=False, escape='"', enforceSchema=False)
    elif source["format"] == "json":
        df = reader.json(paths, multiLine=source.get("multiline", False))
    elif source["format"] == "parquet":
        df = reader.parquet(*paths)
    else:
        raise ValueError("Choose a CSV, JSON or Parquet file.")

    if not df.columns or len(set(c.lower() for c in df.columns)) != len(df.columns):
        raise ValueError("Use a dataset with unique, nonempty column names.")
    for field in df.schema:
        if not field.name.strip() or isinstance(field.dataType, (ArrayType, MapType, StructType)):
            raise ValueError("Use flat records with named columns. Flatten nested values first.")
    return df


def missing(field):
    value = column(field.name)
    condition = value.isNull()
    if isinstance(field.dataType, (FloatType, DoubleType)):
        condition |= F.isnan(value) | (F.abs(value) == float("inf"))
    elif isinstance(field.dataType, StringType):
        condition |= value.rlike(r"^\s*$")
    return condition


def profile_dataset(df):
    fields = list(df.schema)
    expressions = [F.count("*").alias("rows")]
    for i, field in enumerate(fields):
        value = F.when(~missing(field), column(field.name))
        expressions.append(F.count_if(missing(field)).alias(f"missing{i}"))
        if isinstance(field.dataType, NumericType):
            expressions.extend([
                F.min(value).alias(f"min{i}"),
                F.max(value).alias(f"max{i}"),
                F.avg(value.cast("double")).alias(f"avg{i}"),
            ])
    stats = df.agg(*expressions).first().asDict()

    # Limit the size of Spark's expanded plan for many exact distinct counts.
    for start in range(0, len(fields), 6):
        counts = [
            F.count_distinct(F.when(~missing(field), column(field.name))).alias(f"distinct{i}")
            for i, field in enumerate(fields[start:start + 6], start)
        ]
        stats.update(df.agg(*counts).first().asDict())

    details = []
    for i, (name, dtype) in enumerate(df.dtypes):
        details.append({
            "column": name, "type": dtype,
            "missing": stats[f"missing{i}"], "distinct": stats[f"distinct{i}"],
            "missing_pct": 100 * stats[f"missing{i}"] / stats["rows"] if stats["rows"] else None,
            "min": stats.get(f"min{i}"), "max": stats.get(f"max{i}"),
            "average": stats.get(f"avg{i}"),
        })
    missing_cells = sum(c["missing"] for c in details)
    cells = stats["rows"] * len(fields)
    return {"rows": stats["rows"], "columns": len(fields), "types": df.dtypes,
            "missing_cells": missing_cells,
            "completeness_pct": 100 * (cells - missing_cells) / cells if cells else None,
            "details": details}


def prepare_dataset(df, remove_duplicates=False, drop_missing=False):
    if drop_missing:
        df = df.filter(~reduce(or_, (missing(field) for field in df.schema)))
    if remove_duplicates:
        df = df.dropDuplicates()
    return df
