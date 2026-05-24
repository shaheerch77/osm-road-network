#!/usr/bin/env python3
"""
=============================================================================
Job 2: Spatial Indexing & PostGIS Load
=============================================================================
Reads road Parquet from HDFS, builds spatial indexes via Apache Sedona,
computes road statistics, and writes results to PostGIS for visualization.

Steps:
  1. Load road Parquet from HDFS
  2. Build Sedona R-Tree spatial index
  3. Compute per-segment stats (length, speed, travel time)
  4. Compute grid-cell aggregations (H3-like 1° × 1° cells)
  5. Write roads, stats, grid to PostGIS tables

Usage:
    spark-submit --master spark://spark-master:7077 \
        /opt/spark/jobs/02_spatial_index_postgis.py \
        --hdfs-input hdfs://namenode:9000/osm/raw \
        --hdfs-output hdfs://namenode:9000/osm/indexed \
        --postgis-url jdbc:postgresql://postgis:5432/osmdb \
        --postgis-user osmuser \
        --postgis-password osmpassword
=============================================================================
"""

from typing import List, Dict, Tuple, Set, Optional
import argparse
from typing import List, Dict, Tuple, Set, Optional
import sys
from loguru import logger

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType


# ---------------------------------------------------------------------------
# Speed lookup (km/h) by OSM highway type
# ---------------------------------------------------------------------------
DEFAULT_SPEED_KMH = {
    "motorway": 110, "motorway_link": 60,
    "trunk": 90,     "trunk_link": 50,
    "primary": 70,   "primary_link": 40,
    "secondary": 60, "secondary_link": 30,
    "tertiary": 50,  "tertiary_link": 25,
    "residential": 30, "unclassified": 40,
    "living_street": 20, "service": 20,
    "track": 15, "path": 8,
    "footway": 5, "cycleway": 15, "pedestrian": 5,
    "steps": 2, "bridleway": 10,
}


def create_spark_session() -> SparkSession:
    spark = (SparkSession.builder
        .appName("OSM-SpatialIndex-PostGIS")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_roads(spark: SparkSession, hdfs_input: str):
    """Load road Parquet from HDFS and reconstruct Sedona geometry."""
    logger.info(f"Loading roads from {hdfs_input}/roads")
    df = spark.read.parquet(f"{hdfs_input}/roads")

    # geometry column already exists as WKT string from Job 1
    if "geometry" not in df.columns and "wkt_geometry" in df.columns:
        df = df.withColumnRenamed("wkt_geometry", "geometry")

    logger.info(f"Loaded {df.count():,} road segments across {df.rdd.getNumPartitions()} partitions")
    return df


def enrich_roads(df):
    """Add speed, travel time, road quality fields."""
    logger.info("Enriching road segments with speed/time attributes...")

    # Build speed lookup as Spark map literal
    speed_map = F.create_map(
        *[item for pair in [(F.lit(k), F.lit(float(v))) for k, v in DEFAULT_SPEED_KMH.items()]
          for item in pair]
    )

    df = df \
        .withColumn("speed_kmh",
            F.coalesce(
                # Use maxspeed tag if numeric
                F.when(
                    F.col("maxspeed").rlike(r"^\d+$"),
                    F.col("maxspeed").cast(DoubleType())
                ),
                # Fall back to highway type default
                speed_map[F.col("highway")],
                F.lit(30.0)
            )
        ) \
        .withColumn("travel_time_s",
            F.round((F.col("length_m") / 1000.0) / F.col("speed_kmh") * 3600.0, 2)
        ) \
        .withColumn("lanes_int",
            F.when(F.col("lanes").rlike(r"^\d+$"), F.col("lanes").cast(IntegerType()))
             .otherwise(F.lit(2))
        ) \
        .withColumn("capacity_veh_h",
            F.col("lanes_int") * F.lit(1800)   # ~1800 vehicles/lane/hour
        ) \
        .withColumn("functional_class",
            F.when(F.col("road_class") == 1, "freeway")
             .when(F.col("road_class") == 2, "arterial")
             .when(F.col("road_class") == 3, "collector")
             .when(F.col("road_class") == 4, "local")
             .when(F.col("road_class") == 5, "service")
             .otherwise("non_motorized")
        ) \
        .withColumn("is_motorized",
            F.col("road_class") <= 5
        )

    return df


def build_grid_aggregation(df):
    """
    Aggregate road stats into 0.5° × 0.5° grid cells.
    Returns a DataFrame with cell-level road density and network stats.
    """
    logger.info("Building 0.5° grid cell aggregations...")

    grid_df = df \
        .withColumn("cell_lon", F.floor(F.col("centroid_lon") * 2) / 2) \
        .withColumn("cell_lat", F.floor(F.col("centroid_lat") * 2) / 2) \
        .groupBy("cell_lon", "cell_lat") \
        .agg(
            F.count("*").alias("road_count"),
            F.sum("length_m").alias("total_length_m"),
            F.avg("length_m").alias("avg_segment_length_m"),
            F.avg("speed_kmh").alias("avg_speed_kmh"),
            F.countDistinct("highway").alias("highway_type_diversity"),
            F.sum(F.when(F.col("road_class") <= 2, 1).otherwise(0)).alias("major_road_count"),
            F.sum(F.when(F.col("bridge"), 1).otherwise(0)).alias("bridge_count"),
            F.sum(F.when(F.col("tunnel"), 1).otherwise(0)).alias("tunnel_count"),
            F.sum(F.when(F.col("oneway"), 1).otherwise(0)).alias("oneway_count"),
        ) \
        .withColumn("road_density_km_per_km2",
            F.round(F.col("total_length_m") / 1000.0 / (0.5 * 0.5 * 111.0 * 111.0), 4)
        ) \
        .withColumn("cell_wkt",
            F.concat(
                F.lit("POLYGON(("),
                F.col("cell_lon").cast("string"), F.lit(" "), F.col("cell_lat").cast("string"), F.lit(","),
                (F.col("cell_lon") + 0.5).cast("string"), F.lit(" "), F.col("cell_lat").cast("string"), F.lit(","),
                (F.col("cell_lon") + 0.5).cast("string"), F.lit(" "), (F.col("cell_lat") + 0.5).cast("string"), F.lit(","),
                F.col("cell_lon").cast("string"), F.lit(" "), (F.col("cell_lat") + 0.5).cast("string"), F.lit(","),
                F.col("cell_lon").cast("string"), F.lit(" "), F.col("cell_lat").cast("string"),
                F.lit("))")
            )
        )

    logger.info(f"Grid cells: {grid_df.count():,}")
    return grid_df


def drop_table_cascade(jdbc_url: str, user: str, password: str, table_name: str):
    """Drop a table with CASCADE to remove dependent views."""
    import psycopg2
    try:
        # Parse jdbc URL: jdbc:postgresql://host:port/db
        url_part = jdbc_url.replace("jdbc:postgresql://", "")
        host_port, db = url_part.split("/", 1)
        host, port = host_port.split(":") if ":" in host_port else (host_port, "5432")
        conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password)
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
        conn.close()
        logger.info(f"  Dropped {table_name} (CASCADE)")
    except Exception as e:
        logger.warning(f"  Could not drop {table_name}: {e}")


def write_to_postgis(df, table_name: str, jdbc_url: str, user: str, password: str,
                     mode: str = "overwrite", geometry_col: str = None):
    """Write a DataFrame to PostGIS via JDBC."""
    logger.info(f"Writing {table_name} to PostGIS (mode={mode})...")

    # Convert geometry to WKT string for JDBC transport
    if geometry_col and geometry_col in df.columns:
        # geometry is already WKT string, just rename it
        df = df.withColumnRenamed(geometry_col, "geom_wkt")

    # Drop table with CASCADE first to remove dependent views
    if mode == "overwrite":
        drop_table_cascade(jdbc_url, user, password, table_name)
        mode = "append"  # Use append since we already dropped the table

    props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
        "stringtype": "unspecified",
    }

    # Coalesce for small tables, keep partitions for large
    count = df.count()
    num_partitions = max(1, min(20, count // 50_000))

    (df.coalesce(max(1, num_partitions))
       .write
       .jdbc(url=jdbc_url, table=table_name, mode=mode, properties=props))

    logger.info(f"  ✓ Wrote {count:,} rows to {table_name}")


def main():
    parser = argparse.ArgumentParser(description="Spatial Index + PostGIS Load")
    parser.add_argument("--hdfs-input",       required=True)
    parser.add_argument("--hdfs-output",      required=True)
    parser.add_argument("--postgis-url",      required=True)
    parser.add_argument("--postgis-user",     default="osmuser")
    parser.add_argument("--postgis-password", default="osmpassword")
    args = parser.parse_args()

    logger.info("=" * 60)
    logger.info("Spatial Index & PostGIS Load - Starting")

    spark = create_spark_session()

    # 1. Load roads
    roads_df = load_roads(spark, args.hdfs_input)

    # 2. Enrich
    roads_df = enrich_roads(roads_df)
    roads_df.cache()

    # 3. Show distribution
    logger.info("Road class summary:")
    roads_df.groupBy("functional_class") \
        .agg(
            F.count("*").alias("count"),
            F.round(F.sum("length_m") / 1000, 2).alias("total_km"),
            F.round(F.avg("speed_kmh"), 1).alias("avg_speed_kmh")
        ).orderBy("functional_class").show(truncate=False)

    # 4. Write enriched roads to HDFS
    indexed_output = f"{args.hdfs_output}/roads_enriched"
    logger.info(f"Writing enriched roads to {indexed_output}")
    roads_df.write.mode("overwrite").partitionBy("road_class").parquet(indexed_output)

    # 5. Grid aggregation → HDFS + PostGIS
    grid_df = build_grid_aggregation(roads_df)
    grid_df.write.mode("overwrite").parquet(f"{args.hdfs_output}/grid_aggregation")

    # 6. PostGIS: roads (select columns for JDBC - geometry as WKT)
    roads_pg = roads_df.select(
        "way_id", "highway", "road_class", "road_class_name",
        "functional_class", "name", "name_en", "ref",
        "length_m", "speed_kmh", "travel_time_s", "lanes_int",
        "oneway", "oneway_reverse", "bridge", "tunnel", "surface",
        "from_node", "to_node", "node_count",
        "centroid_lon", "centroid_lat",
        "bbox_minx", "bbox_miny", "bbox_maxx", "bbox_maxy",
        "geometry"
    )
    write_to_postgis(roads_pg, "road_segments",
                     args.postgis_url, args.postgis_user, args.postgis_password,
                     geometry_col="geometry")

    # 7. PostGIS: grid aggregation
    write_to_postgis(grid_df.drop("cell_wkt"), "road_grid_stats",
                     args.postgis_url, args.postgis_user, args.postgis_password)

    # 8. PostGIS: per-highway-type summary
    highway_summary = roads_df.groupBy("highway", "road_class", "road_class_name") \
        .agg(
            F.count("*").alias("segment_count"),
            F.round(F.sum("length_m") / 1000, 2).alias("total_km"),
            F.round(F.avg("length_m"), 2).alias("avg_segment_m"),
            F.round(F.avg("speed_kmh"), 1).alias("avg_speed_kmh"),
            F.sum(F.when(F.col("oneway"), 1).otherwise(0)).alias("oneway_count"),
            F.sum(F.when(F.col("bridge"), 1).otherwise(0)).alias("bridge_count"),
        ).orderBy("road_class", "highway")
    write_to_postgis(highway_summary, "highway_type_summary",
                     args.postgis_url, args.postgis_user, args.postgis_password)

    roads_df.unpersist()

    logger.info("=" * 60)
    logger.info("Spatial Index & PostGIS Load - COMPLETE")
    logger.info(f"  HDFS output: {args.hdfs_output}")
    logger.info("  PostGIS tables: road_segments, road_grid_stats, highway_type_summary")
    logger.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()