# OSM Geospatial Road Network Analysis

A complete, production-grade pipeline for parsing, indexing, analysing, and visualising the **OpenStreetMap global road network** using Apache Spark + Sedona, HDFS, PostGIS, Apache Superset, and Kepler.gl — all wired together with Docker Compose.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Data Sources                                   │
│   OSM Planet PBF  ──►  sample-data generator  (synthetic fallback)     │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     Apache Spark + Sedona Cluster                       │
│                                                                         │
│  Job 1: Parse OSM PBF          Job 2: Spatial Index + Enrich            │
│    osmium two-pass handler  ──►  speed / lanes / travel-time            │
│    highway classification       0.5° grid aggregation                  │
│    WKB geometries               write PostGIS + HDFS Parquet            │
│                                                                         │
│  Job 3: Graph Analysis         Job 4: Export for Kepler.gl              │
│    NetworkX DiGraph              per-class GeoJSON                      │
│    Dijkstra shortest paths       centrality CSV                         │
│    betweenness centrality        grid-stats CSV                         │
│    PageRank, communities         kepler_config.json                     │
└──────────────┬──────────────────────────┬───────────────────────────────┘
               │                          │
               ▼                          ▼
┌──────────────────────┐     ┌────────────────────────┐
│        HDFS          │     │        PostGIS          │
│  /osm/raw/roads/     │     │  road_segments          │
│  /osm/raw/nodes/     │     │  road_grid_stats        │
│  /osm/indexed/       │     │  highway_type_summary   │
│  /osm/graph/         │     │  node_centrality        │
└──────────────────────┘     │  shortest_paths         │
                             │  graph_metrics          │
                             │  road_clusters          │
                             └────────────┬────────────┘
                                          │
                    ┌─────────────────────┴──────────────────┐
                    ▼                                        ▼
        ┌───────────────────────┐            ┌──────────────────────────┐
        │   Apache Superset     │            │       Kepler.gl           │
        │  :8088                │            │  :3000                   │
        │  SQL + dashboards     │            │  3-D geospatial canvas   │
        └───────────────────────┘            └──────────────────────────┘
```

---

## Services & Ports

| Service         | URL / Host                    | Credentials          |
|-----------------|-------------------------------|----------------------|
| Spark Master UI | http://localhost:8080         | —                    |
| HDFS NameNode   | http://localhost:9870         | —                    |
| Spark App UI    | http://localhost:4040         | —                    |
| PostGIS         | localhost:5432 db `osmdb`     | osmuser / osmpassword|
| Apache Superset | http://localhost:8088         | admin / admin123     |
| Kepler.gl       | http://localhost:3000         | —                    |

---

## Prerequisites

| Tool          | Minimum version | Notes                            |
|---------------|-----------------|----------------------------------|
| Docker Engine | 24+             | `docker --version`               |
| Docker Compose| 2.20+           | bundled with Docker Desktop      |
| Free RAM      | 16 GB           | 32 GB recommended for planet PBF |
| Free disk     | 50 GB           | 200 GB for full planet           |
| OS            | Linux / macOS / WSL2 | Windows native not tested   |

---

## Quick Start — Sample Data (No PBF download needed)

This mode auto-generates a synthetic road network for five cities (London, New York, Berlin, Tokyo, Sydney) and runs the full pipeline end-to-end.

```bash
# 1. Clone / enter the project
cd osm-road-network

# 2. Build images (≈ 10 min first run; cached afterwards)
docker compose build

# 3. Start the full stack with sample-data pipeline
docker compose --profile pipeline up -d

# 4. Tail the pipeline log
docker compose logs -f pipeline
```

When you see `✅ Pipeline complete`, open:

- **Kepler.gl** → http://localhost:3000
- **Superset** → http://localhost:8088  (admin / admin123)

---

## Full Run — Real OSM PBF Data

### Step 1 — Obtain a PBF file

```bash
# Entire planet (~75 GB compressed)
wget -c https://planet.openstreetmap.org/pbf/planet-latest.osm.pbf \
     -O data/planet-latest.osm.pbf

# Regional extract (recommended for first run — ~130 MB)
wget -c https://download.geofabrik.de/europe/great-britain-latest.osm.pbf \
     -O data/great-britain-latest.osm.pbf
```

### Step 2 — Start infrastructure (no pipeline yet)

```bash
docker compose up -d namenode datanode1 datanode2 \
                     spark-master spark-worker1 spark-worker2 \
                     postgis superset kepler
```

Wait for HDFS to leave safe mode (~60 s):

```bash
docker compose exec namenode hdfs dfsadmin -safemode wait
```

### Step 3 — Run the pipeline manually

```bash
# Copy PBF into the shared volume
docker compose cp data/great-britain-latest.osm.pbf \
                  spark-master:/opt/spark/data/input.osm.pbf

# Execute pipeline inside the Spark master container
docker compose exec spark-master bash /opt/spark/scripts/run_pipeline.sh \
    --input /opt/spark/data/input.osm.pbf \
    --region great-britain \
    --bbox -5.7,49.9,1.8,58.7
```

#### Pipeline flags

| Flag              | Default            | Description                                |
|-------------------|--------------------|--------------------------------------------|
| `--input PATH`    | auto-generated     | Path to .osm.pbf or .osm.xml               |
| `--sample`        | false              | Force synthetic data generation            |
| `--region NAME`   | `london`           | Label used for output naming               |
| `--bbox W,S,E,N`  | `-0.5,51.2,0.5,51.7` | Bounding box for graph analysis          |
| `--road-class N`  | all classes        | Filter by class 1-6 (1=freeway … 6=path)   |
| `--skip-parse`    | false              | Skip Job 1 (re-use existing HDFS raw data) |
| `--skip-index`    | false              | Skip Job 2                                 |
| `--skip-graph`    | false              | Skip Job 3                                 |
| `--skip-export`   | false              | Skip Job 4                                 |

---

## HDFS Data Layout

```
hdfs://namenode:9000/osm/
├── raw/
│   ├── roads/
│   │   ├── road_class=1/   ← freeways    (Parquet, snappy)
│   │   ├── road_class=2/   ← arterials
│   │   ├── road_class=3/   ← collectors
│   │   ├── road_class=4/   ← local roads
│   │   ├── road_class=5/   ← service roads
│   │   └── road_class=6/   ← paths / cycleways
│   ├── nodes/              ← all OSM nodes referenced by roads
│   └── metadata.json
├── indexed/
│   ├── roads_enriched/     ← + speed, lanes, travel_time, capacity
│   └── grid_aggregation/   ← 0.5°×0.5° cell statistics
└── graph/
    ├── shortest_paths/     ← sampled O-D pair results
    ├── node_centrality/    ← betweenness + PageRank per node
    ├── communities/        ← community / cluster membership
    ├── graph_metrics/      ← diameter, density, avg clustering
    └── degree_distribution/
```

---

## PostGIS Schema

### Tables

| Table                  | Key columns                                          |
|------------------------|------------------------------------------------------|
| `road_segments`        | way_id, name, highway_type, road_class, length_m, speed_kmh, geom (LINESTRING 4326) |
| `road_grid_stats`      | cell_id, grid_lon, grid_lat, road_count, total_length_m, avg_speed, geom (POLYGON) |
| `highway_type_summary` | highway_type, segment_count, total_length_km, avg_speed |
| `node_centrality`      | node_id, betweenness_centrality, pagerank, degree, community_id, geom (POINT) |
| `shortest_paths`       | path_id, origin_node, dest_node, path_length_m, travel_time_s, hop_count |
| `graph_metrics`        | metric_name, metric_value, computed_at              |
| `road_clusters`        | cluster_id, node_count, centroid_lon, centroid_lat, geom |

### Views

| View                     | Purpose                                         |
|--------------------------|-------------------------------------------------|
| `v_road_summary`         | Aggregated stats per highway type               |
| `v_top_central_nodes`    | Top-100 nodes by betweenness centrality         |
| `v_road_density_heatmap` | Grid cells with density decile classification  |

### Useful queries

```sql
-- Road length by class
SELECT highway_type, COUNT(*) segments,
       ROUND(SUM(length_m)/1000, 1) AS total_km,
       ROUND(AVG(speed_kmh), 1) AS avg_speed
FROM road_segments
GROUP BY highway_type ORDER BY total_km DESC;

-- Top 10 most central intersections
SELECT node_id, ROUND(betweenness_centrality::numeric, 6) AS bc,
       ROUND(pagerank::numeric, 8) AS pr, degree
FROM node_centrality
ORDER BY betweenness_centrality DESC LIMIT 10;

-- Shortest path summary
SELECT COUNT(*) paths,
       ROUND(AVG(path_length_m)) avg_m,
       ROUND(AVG(travel_time_s)/60, 1) avg_min
FROM shortest_paths;

-- Density grid — top 20 cells
SELECT cell_id, grid_lon, grid_lat,
       road_count, ROUND(total_length_m/1000, 2) km
FROM road_grid_stats
ORDER BY road_count DESC LIMIT 20;
```

---

## Apache Superset — Dashboard Setup

1. Open http://localhost:8088  →  login **admin / admin123**
2. **Settings → Database Connections** — PostGIS is pre-registered as `OSM PostGIS`
3. **SQL Lab** — paste any query from `superset/dashboards/osm_queries.sql`
4. Save queries as charts; assemble into a dashboard named **OSM Road Network**

### Included SQL queries (`osm_queries.sql`)

| # | Name                              |
|---|-----------------------------------|
| 1 | Road summary by type              |
| 2 | Top 20 central nodes              |
| 3 | Density grid heatmap              |
| 4 | Highway type distribution (pie)   |
| 5 | Shortest path length histogram    |
| 6 | Graph-wide metrics                |
| 7 | Road cluster sizes                |
| 8 | Surface type breakdown            |
| 9 | Average speed by class (box)      |
|10 | One-way vs two-way ratio          |

---

## Kepler.gl — Visualisation

Open http://localhost:3000

The app auto-loads exported data from the pipeline:

| Layer              | Data file                  | Encoding                          |
|--------------------|----------------------------|-----------------------------------|
| Road network       | roads_class_*.geojson      | colour by road class              |
| Node centrality    | node_centrality.csv        | circle radius = betweenness score |
| Density grid       | grid_stats.csv             | filled polygon opacity = density  |
| Road clusters      | road_clusters.csv          | colour by community ID            |
| Shortest paths     | shortest_paths.csv         | arc layer O→D                     |

**Controls:**
- Top-left panel: toggle layers on/off, adjust opacity, change colour scale
- Top-right: time playback (if temporal data present), split-map, 3-D mode
- **Upload data** button: drag-and-drop any GeoJSON/CSV for ad-hoc exploration

---

## Jupyter Notebook

A notebook with 6 pre-built analysis sections is at `notebooks/osm_analysis.ipynb`.

To run it:

```bash
# Start a Jupyter container pointed at the project
docker run --rm -p 8888:8888 \
  --network osm-road-network_osm_network \
  -v $(pwd)/notebooks:/home/jovyan/work \
  -e POSTGIS_HOST=postgis \
  jupyter/scipy-notebook:latest
```

Open http://localhost:8888 and run `osm_analysis.ipynb`.

Sections:
1. Road summary bar charts
2. Density heatmap (Matplotlib)
3. Centrality scatter plot
4. Interactive Folium map (dark tiles + road lines + centrality bubbles)
5. Shortest path length histograms
6. Graph metrics interpretation

---

## Road Classification

| Class | OSM highway tags                              | Typical speed |
|-------|-----------------------------------------------|---------------|
| 1     | motorway, motorway_link                       | 110 km/h      |
| 2     | trunk, trunk_link, primary, primary_link      | 80 km/h       |
| 3     | secondary, secondary_link, tertiary           | 60 km/h       |
| 4     | residential, unclassified, living_street      | 30 km/h       |
| 5     | service, track, road                          | 20 km/h       |
| 6     | cycleway, footway, path, pedestrian, steps    | 10 km/h       |

---

## Scaling to the Full Planet

| Concern        | Recommendation                                              |
|----------------|-------------------------------------------------------------|
| RAM            | 32 GB+ host; set `SPARK_WORKER_MEMORY=12g` per worker       |
| Disk           | 500 GB for HDFS volumes; use `tmpfs` for PostGIS WAL        |
| Workers        | Add more `spark-worker` replicas in docker-compose.yml      |
| Graph analysis | Reduce bbox or switch to GraphFrames (distributed PageRank) |
| OSM parsing    | Pre-filter with `osmium extract` before Job 1               |
| PostGIS        | Partition `road_segments` by `road_class`; add BRIN indexes |

```bash
# Pre-filter planet to a continent before parsing
osmium extract \
  --bbox -10.0,35.0,40.0,72.0 \
  planet-latest.osm.pbf \
  -o europe.osm.pbf
```

---

## Troubleshooting

### HDFS stays in safe mode

```bash
docker compose exec namenode hdfs dfsadmin -safemode leave
```

### PostGIS connection refused

```bash
docker compose logs postgis | tail -20
# Wait for: "database system is ready to accept connections"
```

### Spark job OOM

Increase executor memory in `spark/conf/spark-defaults.conf`:

```
spark.executor.memory    8g
spark.driver.memory      4g
```

### Kepler shows blank map

The canvas renderer requires WebGL. Check **chrome://gpu** or try Firefox.  
The app falls back to a 2-D canvas renderer automatically when WebGL is unavailable.

### Pipeline container exits immediately

```bash
docker compose logs pipeline
# Common cause: PostGIS not ready yet — re-run:
docker compose --profile pipeline up pipeline
```

---

## Project Structure

```
osm-road-network/
├── docker-compose.yml              # Full 9-service stack
├── README.md                       # This file
│
├── hdfs-config/
│   ├── core-site.xml
│   └── hdfs-site.xml
│
├── spark/
│   ├── Dockerfile                  # Sedona + osmium + PostGIS JDBC
│   ├── requirements.txt
│   ├── conf/spark-defaults.conf
│   ├── hadoop-conf/
│   │   ├── core-site.xml
│   │   └── hdfs-site.xml
│   └── jobs/
│       ├── 01_parse_osm_pbf.py     # OSM → HDFS Parquet
│       ├── 02_spatial_index_postgis.py  # Enrich + PostGIS load
│       ├── 03_shortest_path_graph.py    # NetworkX graph analysis
│       └── 04_export_kepler.py     # GeoJSON / CSV export
│
├── postgis/
│   └── init/
│       └── 01_init_schema.sql      # Tables, indexes, views, triggers
│
├── superset/
│   ├── Dockerfile
│   ├── superset_config.py
│   ├── init_superset.sh
│   └── dashboards/
│       └── osm_queries.sql         # 10 ready-made analysis queries
│
├── kepler/
│   ├── Dockerfile                  # nginx static server
│   ├── nginx.conf
│   └── app/
│       └── kepler_app.html         # Full Kepler.gl single-page app
│
├── sample-data/
│   └── generate_sample_data.py     # Synthetic OSM data generator
│
├── scripts/
│   ├── run_pipeline.sh             # Master pipeline orchestrator
│   └── wait-and-run.sh             # Docker entrypoint wrapper
│
└── notebooks/
    └── osm_analysis.ipynb          # 6-section Jupyter analysis
```

---

## License

Source code: MIT  
OpenStreetMap data: © OpenStreetMap contributors, [ODbL 1.0](https://www.openstreetmap.org/copyright)
