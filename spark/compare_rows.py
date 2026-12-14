"""Compare Spark outputs, including duplicate rows."""

from pyspark.sql import DataFrame


def assert_same_rows(actual: DataFrame, reference: DataFrame, label: str) -> None:
    if set(actual.columns) != set(reference.columns):
        raise ValueError(f"{label} has different columns from the local reference")
    actual = actual.select(*reference.columns)
    if actual.schema.simpleString() != reference.schema.simpleString():
        raise ValueError(f"{label} has different column types from the local reference")

    # exceptAll compares values and their multiplicity, independent of row order.
    unexpected = actual.exceptAll(reference).limit(1).collect()
    missing = reference.exceptAll(actual).limit(1).collect()
    if unexpected or missing:
        raise ValueError(f"{label} differs from the reference. Unexpected: {unexpected}. Missing: {missing}.")
