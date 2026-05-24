#!/usr/bin/env python3
"""
=============================================================================
Job 1: OSM PBF Parser
=============================================================================
Parses an OpenStreetMap PBF file using osmium-tool, extracts road network
nodes and ways, and writes partitioned Parquet files to HDFS.

Usage:
    spark-submit --master spark://spark-master:7077 \
        /opt/spark/jobs/01_parse_osm_pbf.py \
        --input /osm-input/input.osm.pbf \
        --output hdfs://namenode:9000/osm/raw

Road highway tag mapping (OSM → road class):
    motorway, trunk         → class 1 (freeway/expressway)
    primary, secondary      → class 2 (arterial)
    tertiary                → class 3 (collector)
    residential, unclassified → class 4 (local)
    service, track, path    → class 5 (service/unpaved)
=============================================================================
"""

from typing import List, Dict, Tuple, Set, Optional
import os
from typing import List, Dict, Tuple, Set, Optional
import sys
from typing import List, Dict, Tuple, Set, Optional
import json
from typing import List, Dict, Tuple, Set, Optional
import argparse
from typing import List, Dict, Tuple, Set, Optional
import tempfile
from typing import List, Dict, Tuple, Set, Optional
import subprocess
from pathlib import Path

from typing import List, Dict, Tuple, Set, Optional
import osmium
from typing import List, Dict, Tuple, Set, Optional
import pandas as pd
from typing import List, Dict, Tuple, Set, Optional
import geopandas as gpd
from shapely.geometry import LineString, Point
from loguru import logger

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, LongType, ArrayType, BooleanType
)

# ---------------------------------------------------------------------------
# Road classification mapping
# ---------------------------------------------------------------------------
HIGHWAY_CLASS = {
    "motorway": 1, "motorway_link": 1,
    "trunk": 1,    "trunk_link": 1,
    "primary": 2,  "primary_link": 2,
    "secondary": 2, "secondary_link": 2,
    "tertiary": 3, "tertiary_link": 3,
    "residential": 4, "unclassified": 4, "living_street": 4,
    "service": 5,  "track": 5, "path": 5,
    "footway": 6,  "cycleway": 6, "pedestrian": 6,
    "steps": 6,    "bridleway": 6,
}

ROAD_CLASSES = [
    "freeway_expressway",
    "arterial",
    "collector",
    "local",
    "service_unpaved",
    "non_motorized",
]

# ---------------------------------------------------------------------------
# OSM Handler
# ---------------------------------------------------------------------------
class RoadNetworkHandler(osmium.SimpleHandler):
    """
    Extracts nodes referenced by highway ways and all road way geometries.
    Two-pass strategy:
      Pass 1: collect node IDs referenced by highway ways
      Pass 2: extract node coordinates + way geometries
    """

    def __init__(self):
        super().__init__()
        self.nodes: Dict[int, tuple[float, float]] = {}
        self.ways: List[dict] = []
        self._node_ids_needed: Set[int] = set()
        self._pass = 1
        self._way_buffer_size = 50_000

    # --- Pass 1: collect referenced node IDs ---
    def way_pass1(self, w):
        tags = dict(w.tags)
        if "highway" not in tags:
            return
        hw = tags["highway"]
        if hw in HIGHWAY_CLASS:
            for n in w.nodes:
                self._node_ids_needed.add(n.ref)

    # --- Pass 2: extract data ---
    def node(self, n):
        if self._pass == 2 and n.id in self._node_ids_needed:
            self.nodes[n.id] = (n.location.lon, n.location.lat)

    def way(self, w):
        if self._pass == 1:
            self.way_pass1(w)
            return

        tags = dict(w.tags)
        if "highway" not in tags:
            return
        hw = tags["highway"]
        if hw not in HIGHWAY_CLASS:
            return

        coords = [(n.ref, n.location.lon, n.location.lat)
                  for n in w.nodes
                  if n.location.valid()]
        if len(coords) < 2:
            return

        road_class = HIGHWAY_CLASS[hw]
        oneway = tags.get("oneway", "no") in ("yes", "true", "1", "-1")
        oneway_reverse = tags.get("oneway") == "-1"

        self.ways.append({
            "way_id": w.id,
            "highway": hw,
            "road_class": road_class,
            "road_class_name": ROAD_CLASSES[road_class - 1],
            "name": tags.get("name", ""),
            "name_en": tags.get("name:en", ""),
            "ref": tags.get("ref", ""),
            "maxspeed": tags.get("maxspeed", ""),
            "lanes": tags.get("lanes", ""),
            "surface": tags.get("surface", ""),
            "oneway": oneway,
            "oneway_reverse": oneway_reverse,
            "bridge": tags.get("bridge", "no") == "yes",
            "tunnel": tags.get("tunnel", "no") == "yes",
            "access": tags.get("access", ""),
            "from_node": coords[0][0],
            "to_node": coords[-1][0],
            "node_count": len(coords),
            "coords_lon": [c[1] for c in coords],
            "coords_lat": [c[2] for c in coords],
        })

    def run_two_pass(self, filepath: str):
        """Execute two-pass parsing."""
        logger.info(f"Pass 1: Collecting highway node IDs from {filepath}")
        self._pass = 1
        self.apply_file(filepath, locations=False)
        logger.info(f"  → {len(self._node_ids_needed):,} node IDs needed by {len(self.ways)} buffered ways")

        # Reset ways collected in pass1 (they're incomplete)
        self.ways = []
        self._pass = 2
        logger.info("Pass 2: Extracting nodes and full way geometries")
        self.apply_file(filepath, locations=True)
        logger.info(f"  → Extracted {len(self.nodes):,} nodes, {len(self.ways):,} ways")


# ---------------------------------------------------------------------------
# Convert to GeoDataFrame
# ---------------------------------------------------------------------------
def ways_to_geodataframe(ways: List[dict]) -> gpd.GeoDataFrame:
    """Build a GeoDataFrame from extracted ways."""
    records = []
    for w in ways:
        try:
            coords = list(zip(w["coords_lon"], w["coords_lat"]))
            if len(coords) < 2:
                continue
            geom = LineString(coords)
            length_m = _haversine_length(coords)
            records.append({
                "way_id": w["way_id"],
                "highway": w["highway"],
                "road_class": w["road_class"],
                "road_class_name": w["road_class_name"],
                "name": w["name"],
                "name_en": w["name_en"],
                "ref": w["ref"],
                "maxspeed": w["maxspeed"],
                "lanes": w["lanes"],
                "surface": w["surface"],
                "oneway": w["oneway"],
                "oneway_reverse": w["oneway_reverse"],
                "bridge": w["bridge"],
                "tunnel": w["tunnel"],
                "access": w["access"],
                "from_node": w["from_node"],
                "to_node": w["to_node"],
                "node_count": w["node_count"],
                "length_m": round(length_m, 2),
                "geometry": geom,
            })
        except Exception as e:
            logger.warning(f"Skipping way {w.get('way_id')}: {e}")

    gdf = gpd.GeoDataFrame(records, geometry="geometry", crs="EPSG:4326")
    return gdf


def _haversine_length(coords: List[tuple]) -> float:
    """Approximate road length in metres using haversine formula."""
    import math
    total = 0.0
    for i in range(len(coords) - 1):
        lon1, lat1 = math.radians(coords[i][0]), math.radians(coords[i][1])
        lon2, lat2 = math.radians(coords[i+1][0]), math.radians(coords[i+1][1])
        dlon, dlat = lon2 - lon1, lat2 - lat1
        a = math.sin(dlat/2)**2 + math.cos(lat1)*math.cos(lat2)*math.sin(dlon/2)**2
        total += 6371000 * 2 * math.asin(min(1, math.sqrt(a)))
    return total


# ---------------------------------------------------------------------------
# Spark Schema
# ---------------------------------------------------------------------------
WAYS_SCHEMA = StructType([
    StructField("way_id",         LongType(),    False),
    StructField("highway",        StringType(),  True),
    StructField("road_class",     IntegerType(), True),
    StructField("road_class_name",StringType(),  True),
    StructField("name",           StringType(),  True),
    StructField("name_en",        StringType(),  True),
    StructField("ref",            StringType(),  True),
    StructField("maxspeed",       StringType(),  True),
    StructField("lanes",          StringType(),  True),
    StructField("surface",        StringType(),  True),
    StructField("oneway",         BooleanType(), True),
    StructField("oneway_reverse", BooleanType(), True),
    StructField("bridge",         BooleanType(), True),
    StructField("tunnel",         BooleanType(), True),
    StructField("access",         StringType(),  True),
    StructField("from_node",      LongType(),    True),
    StructField("to_node",        LongType(),    True),
    StructField("node_count",     IntegerType(), True),
    StructField("length_m",       DoubleType(),  True),
    StructField("wkt_geometry",   StringType(),  True),
])


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def create_spark_session() -> SparkSession:
    spark = (SparkSession.builder
        .appName("OSM-PBF-Parser")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    parser = argparse.ArgumentParser(description="Parse OSM PBF → HDFS Parquet")
    parser.add_argument("--input",  required=True, help="Path to .osm.pbf file (local or HDFS)")
    parser.add_argument("--output", required=True, help="HDFS output directory")
    parser.add_argument("--chunk-size", type=int, default=100_000,
                        help="Ways per Spark partition (~100k default)")
    args = parser.parse_args()

    logger.info("=" * 60)
    logger.info("OSM PBF Parser - Starting")
    logger.info(f"  Input : {args.input}")
    logger.info(f"  Output: {args.output}")
    logger.info("=" * 60)

    # If input is on HDFS, download locally first (osmium needs local file)
    local_pbf = args.input
    hdfs_tmp = None
    if args.input.startswith("hdfs://"):
        import tempfile
        hdfs_tmp = tempfile.mktemp(suffix=".osm.pbf")
        logger.info(f"Downloading from HDFS → {hdfs_tmp}")
        subprocess.run(["hdfs", "dfs", "-get", args.input, hdfs_tmp], check=True)
        local_pbf = hdfs_tmp

    # Parse
    handler = RoadNetworkHandler()
    handler.run_two_pass(local_pbf)

    if hdfs_tmp and os.path.exists(hdfs_tmp):
        os.remove(hdfs_tmp)

    logger.info("Building GeoDataFrame...")
    gdf = ways_to_geodataframe(handler.ways)
    logger.info(f"GeoDataFrame: {len(gdf):,} road segments")

    if len(gdf) == 0:
        logger.error("No roads found! Check input file.")
        sys.exit(1)

    # Convert geometry to WKT for Sedona
    gdf["wkt_geometry"] = gdf["geometry"].apply(lambda g: g.wkt)
    gdf_spark = gdf.drop(columns=["geometry", "coords_lon", "coords_lat"], errors="ignore")

    # Create Spark session
    spark = create_spark_session()

    logger.info("Converting to Spark DataFrame...")
    rows = [tuple(row) for row in gdf_spark.itertuples(index=False, name=None)]

    # Chunk into partitions
    chunk = args.chunk_size
    partitions = [rows[i:i+chunk] for i in range(0, len(rows), chunk)]
    logger.info(f"Creating {len(partitions)} partitions (~{chunk:,} ways each)")

    rdd = spark.sparkContext.parallelize(rows, len(partitions) + 1)
    df = spark.createDataFrame(rdd, schema=WAYS_SCHEMA)

    # Use plain Shapely for geometry operations (no Sedona needed)
    from pyspark.sql.functions import udf
    from pyspark.sql.types import DoubleType
    from shapely import wkt as shapely_wkt

    def get_minx(wkt): 
        try: return float(shapely_wkt.loads(wkt).bounds[0])
        except: return None
    def get_miny(wkt):
        try: return float(shapely_wkt.loads(wkt).bounds[1])
        except: return None
    def get_maxx(wkt):
        try: return float(shapely_wkt.loads(wkt).bounds[2])
        except: return None
    def get_maxy(wkt):
        try: return float(shapely_wkt.loads(wkt).bounds[3])
        except: return None
    def get_cx(wkt):
        try: return float(shapely_wkt.loads(wkt).centroid.x)
        except: return None
    def get_cy(wkt):
        try: return float(shapely_wkt.loads(wkt).centroid.y)
        except: return None

    udf_minx = udf(get_minx, DoubleType())
    udf_miny = udf(get_miny, DoubleType())
    udf_maxx = udf(get_maxx, DoubleType())
    udf_maxy = udf(get_maxy, DoubleType())
    udf_cx   = udf(get_cx, DoubleType())
    udf_cy   = udf(get_cy, DoubleType())

    df = df \
        .withColumnRenamed("wkt_geometry", "geometry") \
        .withColumn("bbox_minx",    udf_minx(F.col("geometry"))) \
        .withColumn("bbox_miny",    udf_miny(F.col("geometry"))) \
        .withColumn("bbox_maxx",    udf_maxx(F.col("geometry"))) \
        .withColumn("bbox_maxy",    udf_maxy(F.col("geometry"))) \
        .withColumn("centroid_lon", udf_cx(F.col("geometry"))) \
        .withColumn("centroid_lat", udf_cy(F.col("geometry")))

    # Spatial partitioning: bucket by longitude band
    df = df.withColumn("lon_band",
        F.floor((F.col("centroid_lon") + 180) / 10).cast("int")
    )

    # Summary stats
    logger.info("Road class distribution:")
    df.groupBy("road_class_name").count().orderBy("road_class_name").show(truncate=False)

    # Write partitioned Parquet to HDFS
    output_roads = f"{args.output}/roads"
    logger.info(f"Writing road segments to {output_roads}")
    (df.repartition(50, "road_class", "lon_band")
       .write
       .mode("overwrite")
       .partitionBy("road_class")
       .parquet(output_roads))

    # Write node index
    logger.info("Writing node coordinate index...")
    node_records = [(nid, lon, lat) for nid, (lon, lat) in handler.nodes.items()]
    node_schema = StructType([
        StructField("node_id", LongType(),  False),
        StructField("lon",     DoubleType(), True),
        StructField("lat",     DoubleType(), True),
    ])
    node_rdd = spark.sparkContext.parallelize(node_records, 20)
    node_df = spark.createDataFrame(node_rdd, schema=node_schema)

    output_nodes = f"{args.output}/nodes"
    logger.info(f"Writing node index to {output_nodes}")
    node_df.write.mode("overwrite").parquet(output_nodes)

    # Write metadata JSON to HDFS
    meta = {
        "total_ways": int(df.count()),
        "total_nodes": len(handler.nodes),
        "road_classes": {},
    }
    for row in df.groupBy("road_class_name").count().collect():
        meta["road_classes"][row["road_class_name"]] = int(row["count"])

    # Write metadata using Spark's HDFS connection (no hdfs CLI needed)
    meta_json = json.dumps(meta, indent=2)
    meta_rdd = spark.sparkContext.parallelize([meta_json])
    meta_rdd.saveAsTextFile(f"{args.output}/metadata")
    logger.info("Metadata written to HDFS")

    logger.info("=" * 60)
    logger.info("Parse complete!")
    logger.info(f"  Roads  → {output_roads}")
    logger.info(f"  Nodes  → {output_nodes}")
    logger.info(f"  Meta   → {args.output}/metadata.json")
    logger.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()