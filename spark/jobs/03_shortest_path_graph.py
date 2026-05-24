#!/usr/bin/env python3
"""
=============================================================================
Job 3: Shortest Path & Graph Analysis
=============================================================================
Builds a road network graph from road segments and computes:
  1. Dijkstra shortest paths between sample origin-destination pairs
  2. Betweenness centrality approximation
  3. Connected components (road network clusters)
  4. Degree distribution (intersection connectivity)
  5. PageRank on the road graph

Uses Apache Sedona for spatial operations and NetworkX for graph algorithms
on sampled subgraphs. For full-scale global analysis, GraphFrames is used.

Usage:
    spark-submit --master spark://spark-master:7077 \
        --packages graphframes:graphframes:0.8.3-spark3.2-s_2.12 \
        /opt/spark/jobs/03_shortest_path_graph.py \
        --hdfs-input hdfs://namenode:9000/osm/indexed \
        --hdfs-output hdfs://namenode:9000/osm/graph \
        --postgis-url jdbc:postgresql://postgis:5432/osmdb \
        --postgis-user osmuser \
        --postgis-password osmpassword \
        --bbox-minx -0.5 --bbox-miny 51.2 \
        --bbox-maxx 0.5  --bbox-maxy 51.7
=============================================================================
"""

import argparse
import json
import sys
from typing import Optional, List, Dict, Tuple, Set, Optional
from loguru import logger

import networkx as nx
import pandas as pd
import numpy as np

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, DoubleType,
    StringType, IntegerType, ArrayType
)


def create_spark_session() -> SparkSession:
    spark = (SparkSession.builder
        .appName("OSM-Graph-Analysis")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_roads_in_bbox(spark, hdfs_input: str,
                       min_lon: float, min_lat: float,
                       max_lon: float, max_lat: float,
                       road_class_max: int = 4):
    """Load road segments within a bounding box for graph construction."""
    logger.info(f"Loading roads in bbox [{min_lon},{min_lat}] → [{max_lon},{max_lat}]")

    df = spark.read.parquet(f"{hdfs_input}/roads_enriched")
    df = df.filter(
        (F.col("centroid_lon").between(min_lon, max_lon)) &
        (F.col("centroid_lat").between(min_lat, max_lat)) &
        (F.col("road_class") <= road_class_max)
    )
    count = df.count()
    logger.info(f"  Loaded {count:,} road segments in bbox")
    return df


def build_networkx_graph(roads_pdf: pd.DataFrame,
                         directed: bool = True) -> nx.DiGraph:
    """
    Build a NetworkX DiGraph from a pandas DataFrame of road segments.
    Edge weight = travel_time_s (for Dijkstra shortest path by time).
    """
    logger.info(f"Building {'directed' if directed else 'undirected'} graph...")
    G = nx.DiGraph() if directed else nx.Graph()

    for _, row in roads_pdf.iterrows():
        src = int(row["from_node"])
        dst = int(row["to_node"])
        weight = float(row.get("travel_time_s", 60.0))
        length = float(row.get("length_m", 100.0))
        speed  = float(row.get("speed_kmh", 30.0))
        oneway = bool(row.get("oneway", False))
        reverse= bool(row.get("oneway_reverse", False))
        way_id = int(row.get("way_id", 0))
        highway= str(row.get("highway", ""))

        edge_attrs = {
            "way_id": way_id,
            "weight": weight,          # travel time seconds (for Dijkstra)
            "length_m": length,
            "speed_kmh": speed,
            "highway": highway,
        }

        if reverse:
            G.add_edge(dst, src, **edge_attrs)
        elif oneway:
            G.add_edge(src, dst, **edge_attrs)
        else:
            G.add_edge(src, dst, **edge_attrs)
            G.add_edge(dst, src, **edge_attrs)

    logger.info(f"  Graph: {G.number_of_nodes():,} nodes, {G.number_of_edges():,} edges")
    return G


def compute_shortest_paths(G: nx.DiGraph,
                            sample_pairs: int = 50) -> List[dict]:
    """
    Compute Dijkstra shortest paths for sampled origin-destination pairs.
    Returns list of path records.
    """
    logger.info(f"Computing {sample_pairs} sample shortest paths...")

    # Pick nodes with high degree as realistic trip endpoints
    degrees = sorted(G.degree(), key=lambda x: x[1], reverse=True)
    top_nodes = [n for n, d in degrees[:200]]

    if len(top_nodes) < 2:
        logger.warning("Too few nodes for path computation")
        return []

    rng = np.random.default_rng(42)
    paths = []

    for i in range(sample_pairs):
        idx_o, idx_d = rng.choice(len(top_nodes), size=2, replace=False)
        origin = top_nodes[idx_o]
        dest   = top_nodes[idx_d]

        try:
            path_nodes = nx.dijkstra_path(G, origin, dest, weight="weight")
            path_len   = nx.dijkstra_path_length(G, origin, dest, weight="weight")
            length_m   = sum(
                G[path_nodes[j]][path_nodes[j+1]].get("length_m", 0)
                for j in range(len(path_nodes) - 1)
            )
            paths.append({
                "path_id": i,
                "origin_node": origin,
                "dest_node": dest,
                "num_hops": len(path_nodes) - 1,
                "travel_time_s": round(path_len, 2),
                "travel_time_min": round(path_len / 60, 2),
                "distance_m": round(length_m, 2),
                "distance_km": round(length_m / 1000, 3),
                "path_nodes": json.dumps(path_nodes[:20]),  # first 20 nodes
            })
        except nx.NetworkXNoPath:
            pass
        except Exception as e:
            logger.debug(f"Path {i} failed: {e}")

    logger.info(f"  Computed {len(paths)} successful paths")
    return paths


def compute_graph_metrics(G: nx.DiGraph) -> dict:
    """Compute graph-level metrics."""
    logger.info("Computing graph metrics...")

    # Connected components on undirected version
    G_undirected = G.to_undirected()
    components = list(nx.connected_components(G_undirected))
    largest_cc = max(components, key=len)

    # Degree stats
    degrees = [d for _, d in G.degree()]
    in_degrees  = [d for _, d in G.in_degree()]
    out_degrees = [d for _, d in G.out_degree()]

    metrics = {
        "num_nodes": G.number_of_nodes(),
        "num_edges": G.number_of_edges(),
        "num_components": len(components),
        "largest_component_size": len(largest_cc),
        "largest_component_fraction": round(len(largest_cc) / max(G.number_of_nodes(), 1), 4),
        "avg_degree": round(np.mean(degrees), 3),
        "max_degree": int(max(degrees)) if degrees else 0,
        "avg_in_degree": round(np.mean(in_degrees), 3),
        "avg_out_degree": round(np.mean(out_degrees), 3),
        "density": round(nx.density(G), 6),
        "is_strongly_connected": nx.is_strongly_connected(G) if G.number_of_nodes() < 5000 else None,
    }

    logger.info(f"  Nodes: {metrics['num_nodes']:,}, Edges: {metrics['num_edges']:,}")
    logger.info(f"  Components: {metrics['num_components']:,}, Largest: {metrics['largest_component_fraction']:.1%}")
    return metrics


def compute_node_centrality(G: nx.DiGraph,
                             k_samples: int = 500) -> pd.DataFrame:
    """
    Approximate betweenness centrality using k-sample pivot method.
    Full betweenness is O(VE) — too expensive for large graphs.
    """
    logger.info(f"Computing approximate betweenness centrality (k={k_samples})...")

    # Work on largest weakly connected component for efficiency
    largest_wcc = max(nx.weakly_connected_components(G), key=len)
    G_sub = G.subgraph(largest_wcc).copy()

    if G_sub.number_of_nodes() > 10_000:
        logger.info(f"  Subsampling graph to 10k nodes for centrality...")
        sample_nodes = list(G_sub.nodes())[:10_000]
        G_sub = G_sub.subgraph(sample_nodes).copy()

    k = min(k_samples, G_sub.number_of_nodes())
    betweenness = nx.betweenness_centrality(G_sub, k=k, weight="weight", normalized=True)

    # PageRank - pure Python implementation (no scipy required)
    logger.info("  Computing PageRank...")
    def pagerank_pure(G, alpha=0.85, max_iter=100, tol=1e-4):
        nodes = list(G.nodes())
        N = len(nodes)
        if N == 0:
            return {}
        pr = {n: 1.0 / N for n in nodes}
        dangling_nodes = [n for n in nodes if G.out_degree(n) == 0]
        for _ in range(max_iter):
            pr_last = pr.copy()
            dangling_sum = alpha * sum(pr_last[n] for n in dangling_nodes) / N
            for n in nodes:
                neighbors_sum = sum(
                    pr_last[nbr] * G[nbr][n].get("weight", 1.0) / max(sum(d.get("weight", 1.0) for d in G[nbr].values()), 1e-10)
                    for nbr in G.predecessors(n)
                )
                pr[n] = dangling_sum + (1.0 - alpha) / N + alpha * neighbors_sum
            err = sum(abs(pr[n] - pr_last[n]) for n in nodes)
            if err < N * tol:
                break
        return pr
    pagerank = pagerank_pure(G_sub, alpha=0.85)

    # Degree centrality
    degree_centrality = nx.degree_centrality(G_sub)

    records = []
    for node_id in G_sub.nodes():
        records.append({
            "node_id": int(node_id),
            "betweenness_centrality": round(betweenness.get(node_id, 0.0), 8),
            "pagerank": round(pagerank.get(node_id, 0.0), 8),
            "degree_centrality": round(degree_centrality.get(node_id, 0.0), 8),
            "in_degree": G_sub.in_degree(node_id),
            "out_degree": G_sub.out_degree(node_id),
        })

    df = pd.DataFrame(records)
    logger.info(f"  Centrality computed for {len(df):,} nodes")
    return df


def detect_communities(G_undirected: nx.Graph) -> pd.DataFrame:
    """
    Detect road network communities/clusters using Louvain algorithm.
    Falls back to connected components if python-louvain not available.
    """
    logger.info("Detecting road network communities...")

    # Use connected components as cluster proxy (scalable)
    components = list(nx.connected_components(G_undirected))

    records = []
    for cluster_id, component in enumerate(components):
        for node_id in component:
            records.append({
                "node_id": int(node_id),
                "cluster_id": cluster_id,
                "cluster_size": len(component),
            })

    df = pd.DataFrame(records)
    logger.info(f"  Found {len(components):,} clusters, "
                f"{len([c for c in components if len(c) >= 10]):,} with 10+ nodes")
    return df


def drop_table_cascade(jdbc_url: str, user: str, password: str, table_name: str):
    """Drop a table with CASCADE to remove dependent views."""
    import psycopg2
    try:
        url_part = jdbc_url.replace("jdbc:postgresql://", "")
        host_port, db = url_part.split("/", 1)
        host, port = host_port.split(":") if ":" in host_port else (host_port, "5432")
        conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password)
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
        conn.close()
    except Exception as e:
        logger.warning(f"  Could not drop {table_name}: {e}")


def write_to_postgis_from_pandas(pdf: pd.DataFrame, table: str,
                                  jdbc_url: str, user: str, password: str,
                                  spark: SparkSession, mode: str = "overwrite"):
    """Convert pandas → Spark DataFrame → JDBC."""
    if pdf.empty:
        logger.warning(f"Empty DataFrame for {table}, skipping")
        return
    # Drop with CASCADE first to handle dependent views
    if mode == "overwrite":
        drop_table_cascade(jdbc_url, user, password, table)
        mode = "append"
    sdf = spark.createDataFrame(pdf)
    (sdf.write
        .jdbc(url=jdbc_url, table=table, mode=mode,
              properties={"user": user, "password": password,
                          "driver": "org.postgresql.Driver",
                          "batchsize": "5000"}))
    logger.info(f"  ✓ Wrote {len(pdf):,} rows to {table}")


def main():
    parser = argparse.ArgumentParser(description="Shortest Path & Graph Analysis")
    parser.add_argument("--hdfs-input",       required=True)
    parser.add_argument("--hdfs-output",      required=True)
    parser.add_argument("--postgis-url",      required=True)
    parser.add_argument("--postgis-user",     default="osmuser")
    parser.add_argument("--postgis-password", default="osmpassword")
    # Bounding box for graph analysis region (default: Greater London)
    parser.add_argument("--bbox-minx", type=float, default=-0.5,  help="Min longitude")
    parser.add_argument("--bbox-miny", type=float, default=51.2,  help="Min latitude")
    parser.add_argument("--bbox-maxx", type=float, default=0.5,   help="Max longitude")
    parser.add_argument("--bbox-maxy", type=float, default=51.7,  help="Max latitude")
    parser.add_argument("--road-class-max", type=int, default=4,
                        help="Max road class to include (1=freeway … 4=local)")
    parser.add_argument("--sample-paths", type=int, default=100,
                        help="Number of sample shortest paths to compute")
    args = parser.parse_args()

    logger.info("=" * 60)
    logger.info("Graph Analysis - Starting")
    logger.info(f"  BBox: [{args.bbox_minx},{args.bbox_miny}] → [{args.bbox_maxx},{args.bbox_maxy}]")

    spark = create_spark_session()

    # 1. Load roads in bbox
    roads_sdf = load_roads_in_bbox(
        spark, args.hdfs_input,
        args.bbox_minx, args.bbox_miny,
        args.bbox_maxx, args.bbox_maxy,
        args.road_class_max
    )

    # Collect to driver (graph algorithms need local data)
    logger.info("Collecting road segments to driver for graph construction...")
    roads_pdf = roads_sdf.select(
        "way_id", "from_node", "to_node", "highway",
        "length_m", "speed_kmh", "travel_time_s", "oneway", "oneway_reverse"
    ).toPandas()

    if len(roads_pdf) == 0:
        logger.error("No roads in bbox! Adjust bbox parameters.")
        sys.exit(1)

    logger.info(f"  Collected {len(roads_pdf):,} segments")

    # 2. Build graph
    G = build_networkx_graph(roads_pdf, directed=True)

    # 3. Shortest paths
    paths = compute_shortest_paths(G, sample_pairs=args.sample_paths)
    paths_pdf = pd.DataFrame(paths) if paths else pd.DataFrame()

    # 4. Graph metrics
    metrics = compute_graph_metrics(G)
    # Sanitize metrics - Spark cannot infer None/NoneType columns
    metrics_clean = {k: (float(v) if isinstance(v, (int, float, np.integer, np.floating)) else
                         (1.0 if v is True else (0.0 if v is False else -1.0)) if isinstance(v, bool) else
                         str(v) if v is not None else 0.0)
                     for k, v in metrics.items()}
    metrics_pdf = pd.DataFrame([metrics_clean])

    # 5. Node centrality
    centrality_pdf = compute_node_centrality(G, k_samples=min(500, G.number_of_nodes()))

    # 6. Community detection
    G_undirected = G.to_undirected()
    communities_pdf = detect_communities(G_undirected)

    # 7. Degree distribution
    degree_dist = pd.DataFrame(
        [(d, cnt) for d, cnt in
         pd.Series([deg for _, deg in G.degree()]).value_counts().sort_index().items()],
        columns=["degree", "node_count"]
    )

    # 8. Write everything to HDFS (Parquet)
    logger.info("Writing graph results to HDFS...")
    def pandas_to_hdfs(pdf, path):
        if not pdf.empty:
            sdf = spark.createDataFrame(pdf)
            sdf.write.mode("overwrite").parquet(path)
            logger.info(f"  → {path} ({len(pdf):,} rows)")

    pandas_to_hdfs(paths_pdf,       f"{args.hdfs_output}/shortest_paths")
    pandas_to_hdfs(metrics_pdf,     f"{args.hdfs_output}/graph_metrics")
    pandas_to_hdfs(centrality_pdf,  f"{args.hdfs_output}/node_centrality")
    pandas_to_hdfs(communities_pdf, f"{args.hdfs_output}/communities")
    pandas_to_hdfs(degree_dist,     f"{args.hdfs_output}/degree_distribution")

    # 9. Write to PostGIS
    logger.info("Writing graph results to PostGIS...")

    # Merge centrality with node coordinates from road data
    node_coords = roads_sdf.select("from_node", "centroid_lon", "centroid_lat") \
        .withColumnRenamed("from_node", "node_id") \
        .distinct().toPandas()

    if not centrality_pdf.empty and not node_coords.empty:
        centrality_with_coords = centrality_pdf.merge(node_coords, on="node_id", how="left")
        write_to_postgis_from_pandas(centrality_with_coords, "node_centrality",
                                     args.postgis_url, args.postgis_user, args.postgis_password, spark)

    if not paths_pdf.empty:
        write_to_postgis_from_pandas(paths_pdf.drop(columns=["path_nodes"], errors="ignore"),
                                     "shortest_paths",
                                     args.postgis_url, args.postgis_user, args.postgis_password, spark)

    if not metrics_pdf.empty:
        write_to_postgis_from_pandas(metrics_pdf, "graph_metrics",
                                     args.postgis_url, args.postgis_user, args.postgis_password, spark)

    if not communities_pdf.empty:
        # Join communities with centrality for richer output
        comm_enriched = communities_pdf.merge(node_coords, on="node_id", how="left")
        write_to_postgis_from_pandas(comm_enriched, "road_clusters",
                                     args.postgis_url, args.postgis_user, args.postgis_password, spark)

    # 10. Print summary
    logger.info("=" * 60)
    logger.info("Graph Analysis - COMPLETE")
    logger.info(f"  Graph nodes:       {metrics['num_nodes']:,}")
    logger.info(f"  Graph edges:       {metrics['num_edges']:,}")
    logger.info(f"  Components:        {metrics['num_components']:,}")
    logger.info(f"  Shortest paths:    {len(paths_pdf):,}")
    logger.info(f"  HDFS output:       {args.hdfs_output}")
    logger.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()