"""Coverage of the earthquakes by group: the USGS and GDELT part of the exploratory analysis (MS3).

Input: rows of seismic.coverage_labels (time, mag, depth_km, aftershock, covered) with place_distance_km
and place_region of features.usgs_features. Each group gets the number of earthquakes, the number without
a label (incomplete GDELT window) and the covered share of the labelled ones: of all of them, of the
independent ones (the set the models learn from and are scored on) and of the aftershocks.
A share never counts an earthquake without a label.

Used by scripts/spark_coverage_eda.py. Python 3.8 (Spark containers); plain Spark SQL, no Python UDFs.
"""
from pyspark.sql import functions as F

# lower edges of the bins; a value below the first edge goes to the first bin
MAG_EDGES = [4.5, 5.0, 6.0, 7.0]
PLACE_DIST_EDGES = [0, 10, 25, 50, 100, 200]
DEPTH_EDGES = [0, 10, 35, 70, 150, 300]
NO_PLACE = -1.0  # place_dist_bin_km when USGS names only a region (no distance to a place)

COUNT_COLUMNS = ["quakes", "no_label", "labelled", "pct_all", "independent", "pct_independent",
                 "aftershocks", "pct_aftershocks"]


def bin_floor(col, edges):
    """Lower edge of the bin the value falls into (as double); NULL stays NULL."""
    expr = F.lit(float(edges[0]))
    for edge in edges[1:]:
        expr = F.when(col >= edge, F.lit(float(edge))).otherwise(expr)
    return F.when(col.isNotNull(), expr)


def with_groups(df):
    """Adds the grouping columns: year, month, mag_bin, place_dist_bin_km, depth_bin_km."""
    return (
        df
        .withColumn("year", F.year("time"))
        .withColumn("month", F.date_format("time", "yyyy-MM"))
        .withColumn("mag_bin", bin_floor(F.col("mag"), MAG_EDGES))
        .withColumn("place_dist_bin_km",
                    F.coalesce(bin_floor(F.col("place_distance_km"), PLACE_DIST_EDGES), F.lit(NO_PLACE)))
        .withColumn("depth_bin_km", bin_floor(F.col("depth_km"), DEPTH_EDGES))
    )


def _pct_covered(condition):
    """Covered share in % of the rows that meet the condition (NULL when there is none)."""
    return F.round(100 * F.avg(F.when(condition, F.col("covered").cast("int"))), 1)


def coverage_by(df, *dims):
    """One row per group of dims (none: one row for all) with COUNT_COLUMNS, ordered by dims."""
    labelled = F.col("covered").isNotNull()
    independent = labelled & ~F.col("aftershock")
    aftershock = labelled & F.col("aftershock")
    grouped = df.groupBy(*dims) if dims else df.groupBy()
    out = grouped.agg(
        F.count(F.lit(1)).alias("quakes"),
        F.sum((~labelled).cast("int")).alias("no_label"),
        F.sum(labelled.cast("int")).alias("labelled"),
        _pct_covered(labelled).alias("pct_all"),
        F.sum(independent.cast("int")).alias("independent"),
        _pct_covered(independent).alias("pct_independent"),
        F.sum(aftershock.cast("int")).alias("aftershocks"),
        _pct_covered(aftershock).alias("pct_aftershocks"),
    )
    return out.orderBy(*dims) if dims else out
