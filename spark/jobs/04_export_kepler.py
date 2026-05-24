#!/usr/bin/env python3
"""
=============================================================================
Job 4: Export to Kepler.gl GeoJSON / CSV
=============================================================================
Reads processed road data from HDFS and PostGIS and exports:
  1. Road segments GeoJSON (sampled by road class)
  2. Node centrality CSV
  3. Grid statistics CSV
  4. Shortest paths GeoJSON
  5. Road clusters GeoJSON

All outputs go to /osm-output (shared with Kepler.gl nginx container).

Usage:
    spark-submit --master spark://spark-master:7077 \
        /opt/spark/jobs/04_export_kepler.py \
        --hdfs-input hdfs://namenode:9000/osm/indexed \
        --graph-input hdfs://namenode:9000/osm/graph \
        --output-dir /osm-output \
        --postgis-url jdbc:postgresql://postgis:5432/osmdb \
        --postgis-user osmuser \
        --postgis-password osmpassword \
        --max-roads 50000
=============================================================================
"""

from typing import List, Dict, Tuple, Set, Optional
import argparse
from typing import List, Dict, Tuple, Set, Optional
import json
import numpy as np

class NumpyEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, (np.integer,)): return int(obj)
        if isinstance(obj, (np.floating,)): return float(obj)
        if isinstance(obj, (np.bool_,)): return bool(obj)
        if isinstance(obj, np.ndarray): return obj.tolist()
        return super().default(obj)
from typing import List, Dict, Tuple, Set, Optional
import os
from pathlib import Path
from loguru import logger

from typing import List, Dict, Tuple, Set, Optional
import pandas as pd
from typing import List, Dict, Tuple, Set, Optional
import geopandas as gpd
from shapely import wkt as shapely_wkt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session():
    spark = (SparkSession.builder
        .appName("OSM-Kepler-Export")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_postgis_table(spark, jdbc_url: str, user: str, password: str,
                        table: str) -> pd.DataFrame:
    """Read a PostGIS table via JDBC."""
    try:
        sdf = (spark.read
               .format("jdbc")
               .option("url", jdbc_url)
               .option("dbtable", table)
               .option("user", user)
               .option("password", password)
               .option("driver", "org.postgresql.Driver")
               .load())
        pdf = sdf.toPandas()
        logger.info(f"  Read {len(pdf):,} rows from {table}")
        return pdf
    except Exception as e:
        logger.warning(f"  Could not read {table}: {e}")
        return pd.DataFrame()


def roads_to_geojson(pdf: pd.DataFrame, output_path: str,
                     geom_col: str = "geom_wkt"):
    """Convert road DataFrame to GeoJSON file."""
    if pdf.empty:
        logger.warning(f"Empty roads DataFrame, skipping {output_path}")
        return

    try:
        geoms = pdf[geom_col].apply(lambda w: shapely_wkt.loads(w) if w else None)
        pdf = pdf.drop(columns=[geom_col])
        gdf = gpd.GeoDataFrame(pdf, geometry=geoms, crs="EPSG:4326")
        gdf = gdf.dropna(subset=["geometry"])
        gdf.to_file(output_path, driver="GeoJSON")
        size_mb = os.path.getsize(output_path) / 1_048_576
        logger.info(f"  ✓ {output_path} ({len(gdf):,} features, {size_mb:.1f} MB)")
    except Exception as e:
        logger.error(f"  Failed to write {output_path}: {e}")


def generate_kepler_config(layers: List[dict]) -> dict:
    """Generate a Kepler.gl config JSON for preloaded map."""
    return {
        "version": "v1",
        "config": {
            "visState": {
                "filters": [],
                "layers": layers,
                "interactionConfig": {
                    "tooltip": {
                        "fieldsToShow": {
                            layer["config"]["dataId"]: [
                                {"name": "highway", "format": None},
                                {"name": "name", "format": None},
                                {"name": "length_m", "format": ".0f"},
                                {"name": "speed_kmh", "format": ".0f"},
                            ]
                            for layer in layers
                        },
                        "compareMode": False,
                        "enabled": True,
                    }
                },
                "layerBlending": "normal",
            },
            "mapState": {
                "bearing": 0,
                "latitude": 51.5,
                "longitude": -0.1,
                "pitch": 0,
                "zoom": 10,
            },
            "mapStyle": {
                "styleType": "dark",
                "topLayerGroups": {},
                "visibleLayerGroups": {
                    "label": True,
                    "road": False,
                    "border": False,
                    "building": True,
                    "water": True,
                    "land": True,
                },
            },
        }
    }


ROAD_COLORS = {
    1: [231, 76, 60],    # Red - freeway
    2: [230, 126, 34],   # Orange - arterial
    3: [241, 196, 15],   # Yellow - collector
    4: [149, 165, 166],  # Grey - local
    5: [189, 195, 199],  # Light grey - service
}


def main():
    parser = argparse.ArgumentParser(description="Export for Kepler.gl")
    parser.add_argument("--hdfs-input",       required=True)
    parser.add_argument("--graph-input",      required=True)
    parser.add_argument("--output-dir",       default="/osm-output")
    parser.add_argument("--postgis-url",      required=True)
    parser.add_argument("--postgis-user",     default="osmuser")
    parser.add_argument("--postgis-password", default="osmpassword")
    parser.add_argument("--max-roads",        type=int, default=50_000,
                        help="Max road segments per class to export")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)

    logger.info("=" * 60)
    logger.info("Kepler.gl Export - Starting")

    spark = create_spark_session()

    # -----------------------------------------------------------------------
    # 1. Road segments (sampled per class)
    # -----------------------------------------------------------------------
    logger.info("Exporting road segments...")
    roads_pdf = read_postgis_table(spark, args.postgis_url,
                                    args.postgis_user, args.postgis_password,
                                    "road_segments")

    kepler_layers = []
    if not roads_pdf.empty and "geom_wkt" in roads_pdf.columns:
        for rc in sorted(roads_pdf["road_class"].unique()):
            class_df = roads_pdf[roads_pdf["road_class"] == rc].copy()
            if len(class_df) > args.max_roads:
                class_df = class_df.sample(n=args.max_roads, random_state=42)

            rc_name = class_df["road_class_name"].iloc[0] if "road_class_name" in class_df.columns else f"class_{rc}"
            out_path = f"{args.output_dir}/roads_class_{rc}_{rc_name}.geojson"
            roads_to_geojson(class_df, out_path)

            color = ROAD_COLORS.get(int(rc), [100, 100, 100])
            kepler_layers.append({
                "id": f"roads_class_{rc}",
                "type": "geojson",
                "config": {
                    "dataId": f"roads_class_{rc}",
                    "label": f"Roads: {rc_name}",
                    "color": color,
                    "columns": {"geojson": "_geojson"},
                    "isVisible": rc <= 3,
                    "visConfig": {
                        "opacity": 0.8,
                        "strokeOpacity": 0.8,
                        "thickness": 0.5 + (5 - rc) * 0.5,
                        "strokeColor": color,
                        "colorRange": {
                            "name": "Global Warming",
                            "type": "sequential",
                            "category": "Uber",
                            "colors": ["#5A1846", "#900C3F", "#C70039", "#E3611C", "#F1920E", "#FFC300"],
                        },
                        "stroked": True,
                        "filled": False,
                    },
                },
            })

    # -----------------------------------------------------------------------
    # 2. Node centrality heatmap
    # -----------------------------------------------------------------------
    logger.info("Exporting node centrality...")
    centrality_pdf = read_postgis_table(spark, args.postgis_url,
                                         args.postgis_user, args.postgis_password,
                                         "node_centrality")
    if not centrality_pdf.empty:
        cols = ["node_id", "centroid_lon", "centroid_lat",
                "betweenness_centrality", "pagerank", "degree_centrality",
                "in_degree", "out_degree"]
        export_cols = [c for c in cols if c in centrality_pdf.columns]
        centrality_pdf[export_cols].to_csv(
            f"{args.output_dir}/node_centrality.csv", index=False
        )
        logger.info(f"  ✓ node_centrality.csv ({len(centrality_pdf):,} rows)")

    # -----------------------------------------------------------------------
    # 3. Grid statistics CSV (for Kepler heatmap layer)
    # -----------------------------------------------------------------------
    logger.info("Exporting grid statistics...")
    grid_pdf = read_postgis_table(spark, args.postgis_url,
                                   args.postgis_user, args.postgis_password,
                                   "road_grid_stats")
    if not grid_pdf.empty:
        # Add cell centroid for point-based heatmap
        grid_pdf["center_lon"] = grid_pdf["cell_lon"] + 0.25
        grid_pdf["center_lat"] = grid_pdf["cell_lat"] + 0.25
        grid_pdf.to_csv(f"{args.output_dir}/grid_stats.csv", index=False)
        logger.info(f"  ✓ grid_stats.csv ({len(grid_pdf):,} cells)")

    # -----------------------------------------------------------------------
    # 4. Highway type summary
    # -----------------------------------------------------------------------
    hw_pdf = read_postgis_table(spark, args.postgis_url,
                                 args.postgis_user, args.postgis_password,
                                 "highway_type_summary")
    if not hw_pdf.empty:
        hw_pdf.to_csv(f"{args.output_dir}/highway_summary.csv", index=False)

    # -----------------------------------------------------------------------
    # 5. Road clusters
    # -----------------------------------------------------------------------
    logger.info("Exporting road clusters...")
    clusters_pdf = read_postgis_table(spark, args.postgis_url,
                                       args.postgis_user, args.postgis_password,
                                       "road_clusters")
    if not clusters_pdf.empty:
        # Only export top 50 largest clusters
        top_clusters = clusters_pdf.nlargest(
            min(len(clusters_pdf), 200_000), "cluster_size"
        )
        top_clusters.to_csv(f"{args.output_dir}/road_clusters.csv", index=False)
        logger.info(f"  ✓ road_clusters.csv ({len(top_clusters):,} rows)")

    # -----------------------------------------------------------------------
    # 6. Shortest paths summary
    # -----------------------------------------------------------------------
    paths_pdf = read_postgis_table(spark, args.postgis_url,
                                    args.postgis_user, args.postgis_password,
                                    "shortest_paths")
    if not paths_pdf.empty:
        paths_pdf.to_csv(f"{args.output_dir}/shortest_paths.csv", index=False)
        logger.info(f"  ✓ shortest_paths.csv ({len(paths_pdf):,} paths)")

    # -----------------------------------------------------------------------
    # 7. Write Kepler.gl config
    # -----------------------------------------------------------------------
    kepler_config = generate_kepler_config(kepler_layers)
    config_path = f"{args.output_dir}/kepler_config.json"
    with open(config_path, "w") as f:
        json.dump(kepler_config, f, indent=2, cls=NumpyEncoder)
    logger.info(f"  ✓ kepler_config.json")

    # -----------------------------------------------------------------------
    # 8. Write index manifest for Kepler UI
    # -----------------------------------------------------------------------
    manifest = {
        "exported_at": pd.Timestamp.now().isoformat(),
        "files": {
            "roads_geojson": [
                f"roads_class_{rc}_{ROAD_COLORS.get(rc, [0,0,0])}.geojson"
                for rc in range(1, 6)
            ],
            "node_centrality": "node_centrality.csv",
            "grid_stats": "grid_stats.csv",
            "road_clusters": "road_clusters.csv",
            "shortest_paths": "shortest_paths.csv",
            "highway_summary": "highway_summary.csv",
            "kepler_config": "kepler_config.json",
        }
    }
    with open(f"{args.output_dir}/manifest.json", "w") as f:
        json.dump(manifest, f, indent=2, cls=NumpyEncoder)

    logger.info("=" * 60)
    logger.info("Kepler.gl Export - COMPLETE")
    logger.info(f"  Output dir: {args.output_dir}")
    logger.info("  Load kepler_config.json in Kepler.gl to restore full map")
    logger.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()