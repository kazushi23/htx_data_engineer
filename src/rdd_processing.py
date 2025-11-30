# rdd_processing.py
from pyspark import RDD, Row
from pyspark.sql import SparkSession


# ----------------------------------------------------
# Generic Helpers
# ----------------------------------------------------

def load_parquet_rdd(spark: SparkSession, path: str) -> RDD[Row]:
    """Load a Parquet file into an RDD."""
    print("path: ", path)
    return spark.read.parquet(path).rdd


def key_from_row(row: Row, *fields):
    """Extract a tuple key from specified Row fields."""
    return tuple(row[f] for f in fields)


# ----------------------------------------------------
# Duplicate Removal
# ----------------------------------------------------

def remove_duplicate_by_key(rdd: RDD[Row], *keys: str) -> RDD[Row]:
    """
    Remove duplicates using *multiple* fields as a unique key.
    Example:
        remove_duplicate_by_key(rdd, "detection_oid")
        remove_duplicate_by_key(rdd, "geo", "item")
    """
    rdd_pairs = rdd.map(lambda row: (key_from_row(row, *keys), row))
    return rdd_pairs.reduceByKey(lambda a, b: a).map(lambda x: x[1])


# ----------------------------------------------------
# Aggregation Logic
# ----------------------------------------------------

def aggregate_occurrence(rdd: RDD[Row], *group_keys: str):
    """
    Group occurrences by dynamic keys:
        rdd.map -> ((key1, key2, ...), 1)
        reduceByKey -> count
        return RDD[(group_key_tuple, count)]
    """
    rdd_mapped = rdd.map(lambda row: (key_from_row(row, *group_keys), 1))
    rdd_reduced = rdd_mapped.reduceByKey(lambda a, b: a + b)
    return rdd_reduced


# ----------------------------------------------------
# Ranking logic
# ----------------------------------------------------

def rank_occurrence(rdd: RDD, top_x: int):
    """
    rdd is: (group_key_tuple, count)
    Example grouping key: (geo, item)
    We want ranks per first element (geo)
    """

    # ( (geo, item), count ) -> (geo, (item, count))
    rdd_grouped = rdd.map(lambda x: (x[0][0], (x[0][1], x[1])))

    # groupByKey -> geo -> list[(item, count)]
    rdd_grouped = rdd_grouped.groupByKey()

    def compute_top_n(geo, values):
        sorted_values = sorted(values, key=lambda x: x[1], reverse=True)
        top_values = sorted_values[:top_x]
        return [
            (geo, rank + 1, item) for rank, (item, _) in enumerate(top_values)
            ]

    return rdd_grouped.flatMap(lambda row: compute_top_n(row[0], row[1]))


# ----------------------------------------------------
# Pipeline Assembly
# ----------------------------------------------------

def compute_item_ranking(
    rdd: RDD[Row],
    dedupe_keys=("detection_oid",),
    group_keys=("geographical_location_oid", "item_name"),
    top_x=10,
):
    """
    Full dynamic pipeline:
    - dedupe using any fields
    - aggregate using any group keys
    - rank top_x
    """

    rdd_unique = remove_duplicate_by_key(rdd, *dedupe_keys)
    rdd_agg = aggregate_occurrence(rdd_unique, *group_keys)
    return rank_occurrence(rdd_agg, top_x)
