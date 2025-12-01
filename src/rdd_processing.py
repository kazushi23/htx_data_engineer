# rdd_processing.py
from pyspark import RDD
from pyspark.sql.types import Row
from pyspark.sql import SparkSession
import random


# ----------------------------------------------------
# Generic Helpers
# ----------------------------------------------------

def load_parquet_rdd(spark: SparkSession, path: str) -> RDD[Row]:
    """Load a Parquet file into an RDD."""
    return spark.read.parquet(path).rdd


def key_from_row(row: Row, *fields):
    """Extract a tuple key from specified Row fields."""
    return tuple(row[f] for f in fields)


def salt_key(key, salt_factor=5):
    """
    Salt a key by prefixing with a random integer in range [0, salt_factor-1].
    Example:
        key = 1  -> "3_1"
        key = (1, "car") -> (3, 1, "car")
    """
    salt = random.randint(0, salt_factor - 1)

    if isinstance(key, tuple):
        return (salt,) + key
    return (salt, key)


def detect_skewed_geos(
    rdd: RDD[Row],
    geo_key="geographical_location_oid",
    threshold_ratio=2.0
):
    """
    Returns list of skewed geos which exceed `threshold_ratio` * mean count.
    """
    # Count per geo: (geo, 1) -> reduce
    geo_counts = (
        rdd.map(lambda row: (row[geo_key], 1))
           .reduceByKey(lambda a, b: a + b)  # type: ignore
           .collect()
    )

    # Compute mean
    total = sum(c for _, c in geo_counts)
    mean = total / len(geo_counts)

    # Identify skewed keys
    skewed = [geo for geo, c in geo_counts if c > mean * threshold_ratio]

    return skewed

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
    rdd_reduced = rdd_mapped.reduceByKey(lambda a, b: a + b)  # type: ignore
    return rdd_reduced


def aggregate_occurrence_skewed(
    rdd: RDD[Row],
    skewed_keys: list,
    group_keys: tuple,
    salt_factor=5
):
    """
    Same as aggregate_occurrence but salts group keys for skewed geos.
    """

    def map_with_salt(row):
        """
        If geo in skewed_keys, salt the geo portion of the group key.
        """
        key_tuple = key_from_row(row, *group_keys)
        geo = key_tuple[0]

        if geo in skewed_keys:
            salted_key = salt_key(key_tuple, salt_factor=salt_factor)
            return (salted_key, 1)

        return (key_tuple, 1)

    rdd_mapped = rdd.map(map_with_salt)
    rdd_reduced = rdd_mapped.reduceByKey(lambda a, b: a + b)  # type: ignore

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


def compute_item_ranking_skewed(
    rdd: RDD[Row],
    skewed_keys: list,
    dedupe_keys=("detection_oid",),
    group_keys=("geographical_location_oid", "item_name"),
    salt_factor=5,
    top_x=10,
):
    """
    Skew-aware version of compute_item_ranking.
    Adds salting for skewed geos before aggregation.
    """

    # Step 1 — Dedupe
    rdd_unique = remove_duplicate_by_key(rdd, *dedupe_keys)

    # Step 2 — Skew-aware aggregation
    rdd_agg = aggregate_occurrence_skewed(
        rdd_unique,
        skewed_keys=skewed_keys,
        group_keys=group_keys,
        salt_factor=salt_factor
    )

    # Step 3 — Ranking (same as base pipeline)
    return rank_occurrence(rdd_agg, top_x)
