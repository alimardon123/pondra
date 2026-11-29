"""PySpark's `pyspark.sql.types`, for `pondra.spark`: `from pondra.spark.types import StructType` (the import a
PySpark job makes), enough for schemas and casts. A type's `simpleString()` is its text as PySpark writes it."""


class _T:
    def __init__(self, *args):
        self.args = args

    def simpleString(self):
        name = type(self).__name__[:-4].lower()
        return {"integer": "int", "long": "bigint", "short": "smallint"}.get(name, name) + (f"({','.join(map(str, self.args))})" if self.args else "")


class ArrayType(_T):
    """A list of `elementType`: its text is `array<…>`, and createDataFrame makes a list column of it."""

    def __init__(self, elementType=None, containsNull=True):
        self.elementType = elementType

    def simpleString(self):
        return f"array<{self.elementType.simpleString()}>"


class StructField:
    def __init__(self, name, dataType, nullable=True):
        self.name, self.dataType, self.nullable = name, dataType, nullable


class StructType:
    def __init__(self, fields=None):
        self.fields = list(fields or [])

    def add(self, name, dataType, nullable=True):
        self.fields.append(StructField(name, dataType, nullable))
        return self


for _n in ("String", "Integer", "Long", "Short", "Byte", "Double", "Float", "Boolean", "Date", "Timestamp", "Decimal", "Binary"):
    globals()[f"{_n}Type"] = type(f"{_n}Type", (_T,), {})
