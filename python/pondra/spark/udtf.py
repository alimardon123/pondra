"""PySpark's `pyspark.sql.udtf` analyze types, for `pondra.spark`: `from pondra.spark.udtf import AnalyzeArgument, AnalyzeResult`.

A table function's `analyze` is given one `AnalyzeArgument` per argument of the call, and answers an `AnalyzeResult`
whose schema gives the columns of its rows.
"""
from dataclasses import dataclass


@dataclass
class AnalyzeArgument:
    """One argument of a call: its Spark type (`dataType`), its value (a literal's), whether it is a table, and whether it is a constant."""
    dataType: object
    value: object
    isTable: bool
    tableSchema: object = None
    isConstantExpression: bool = True


@dataclass
class AnalyzeResult:
    """What `analyze` answers: the schema of the rows (a StructType, or a DDL string), and how they are partitioned and ordered."""
    schema: object
    withSinglePartition: bool = False
    partitionBy: tuple = ()
    orderBy: tuple = ()
    select: tuple = ()
