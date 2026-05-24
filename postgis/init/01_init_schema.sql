-- =============================================================================
-- PostGIS Initialization: OSM Road Network Database
-- Runs on first container start via /docker-entrypoint-initdb.d/
-- =============================================================================

-- Enable extensions
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_topology;
DO $$ BEGIN
  CREATE EXTENSION IF NOT EXISTS pgrouting;
EXCEPTION WHEN OTHERS THEN
  RAISE NOTICE 'pgrouting not available, skipping';
END $$;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- =============================================================================
-- Table: road_segments
-- Core road network data loaded from Spark/HDFS
-- =============================================================================
CREATE TABLE IF NOT EXISTS road_segments (
    id              BIGSERIAL PRIMARY KEY,
    way_id          BIGINT        NOT NULL,
    highway         VARCHAR(64),
    road_class      SMALLINT,
    road_class_name VARCHAR(32),
    functional_class VARCHAR(32),
    name            TEXT,
    name_en         TEXT,
    ref             VARCHAR(64),
    length_m        DOUBLE PRECISION,
    speed_kmh       DOUBLE PRECISION,
    travel_time_s   DOUBLE PRECISION,
    lanes_int       SMALLINT,
    oneway          BOOLEAN DEFAULT FALSE,
    oneway_reverse  BOOLEAN DEFAULT FALSE,
    bridge          BOOLEAN DEFAULT FALSE,
    tunnel          BOOLEAN DEFAULT FALSE,
    surface         VARCHAR(64),
    from_node       BIGINT,
    to_node         BIGINT,
    node_count      INT,
    centroid_lon    DOUBLE PRECISION,
    centroid_lat    DOUBLE PRECISION,
    bbox_minx       DOUBLE PRECISION,
    bbox_miny       DOUBLE PRECISION,
    bbox_maxx       DOUBLE PRECISION,
    bbox_maxy       DOUBLE PRECISION,
    geom_wkt        TEXT,
    geom            GEOMETRY(LINESTRING, 4326),
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_road_segments_way_id     ON road_segments(way_id);
CREATE INDEX IF NOT EXISTS idx_road_segments_road_class ON road_segments(road_class);
CREATE INDEX IF NOT EXISTS idx_road_segments_highway    ON road_segments(highway);
CREATE INDEX IF NOT EXISTS idx_road_segments_from_node  ON road_segments(from_node);
CREATE INDEX IF NOT EXISTS idx_road_segments_to_node    ON road_segments(to_node);
CREATE INDEX IF NOT EXISTS idx_road_segments_geom       ON road_segments USING GIST(geom);
CREATE INDEX IF NOT EXISTS idx_road_segments_centroid   ON road_segments(centroid_lon, centroid_lat);

-- =============================================================================
-- Table: road_grid_stats
-- 0.5° × 0.5° grid cell road density statistics
-- =============================================================================
CREATE TABLE IF NOT EXISTS road_grid_stats (
    id                      BIGSERIAL PRIMARY KEY,
    cell_lon                DOUBLE PRECISION NOT NULL,
    cell_lat                DOUBLE PRECISION NOT NULL,
    road_count              BIGINT,
    total_length_m          DOUBLE PRECISION,
    avg_segment_length_m    DOUBLE PRECISION,
    avg_speed_kmh           DOUBLE PRECISION,
    highway_type_diversity  BIGINT,
    major_road_count        BIGINT,
    bridge_count            BIGINT,
    tunnel_count            BIGINT,
    oneway_count            BIGINT,
    road_density_km_per_km2 DOUBLE PRECISION,
    cell_geom               GEOMETRY(POLYGON, 4326),
    created_at              TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_grid_stats_cell     ON road_grid_stats(cell_lon, cell_lat);
CREATE INDEX IF NOT EXISTS idx_grid_stats_density  ON road_grid_stats(road_density_km_per_km2);
CREATE INDEX IF NOT EXISTS idx_grid_stats_geom     ON road_grid_stats USING GIST(cell_geom);

-- =============================================================================
-- Table: highway_type_summary
-- Per-highway-type aggregated statistics
-- =============================================================================
CREATE TABLE IF NOT EXISTS highway_type_summary (
    id              BIGSERIAL PRIMARY KEY,
    highway         VARCHAR(64),
    road_class      SMALLINT,
    road_class_name VARCHAR(32),
    segment_count   BIGINT,
    total_km        DOUBLE PRECISION,
    avg_segment_m   DOUBLE PRECISION,
    avg_speed_kmh   DOUBLE PRECISION,
    oneway_count    BIGINT,
    bridge_count    BIGINT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_hw_summary_highway ON highway_type_summary(highway);

-- =============================================================================
-- Table: node_centrality
-- Graph centrality metrics per road network node (intersection)
-- =============================================================================
CREATE TABLE IF NOT EXISTS node_centrality (
    id                      BIGSERIAL PRIMARY KEY,
    node_id                 BIGINT NOT NULL,
    betweenness_centrality  DOUBLE PRECISION,
    pagerank                DOUBLE PRECISION,
    degree_centrality       DOUBLE PRECISION,
    in_degree               INT,
    out_degree              INT,
    centroid_lon            DOUBLE PRECISION,
    centroid_lat            DOUBLE PRECISION,
    geom                    GEOMETRY(POINT, 4326),
    created_at              TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_centrality_node_id    ON node_centrality(node_id);
CREATE INDEX IF NOT EXISTS idx_centrality_betweenness ON node_centrality(betweenness_centrality DESC);
CREATE INDEX IF NOT EXISTS idx_centrality_pagerank    ON node_centrality(pagerank DESC);
CREATE INDEX IF NOT EXISTS idx_centrality_geom        ON node_centrality USING GIST(geom);

-- =============================================================================
-- Table: shortest_paths
-- Sample shortest path results
-- =============================================================================
CREATE TABLE IF NOT EXISTS shortest_paths (
    id              BIGSERIAL PRIMARY KEY,
    path_id         INT,
    origin_node     BIGINT,
    dest_node       BIGINT,
    num_hops        INT,
    travel_time_s   DOUBLE PRECISION,
    travel_time_min DOUBLE PRECISION,
    distance_m      DOUBLE PRECISION,
    distance_km     DOUBLE PRECISION,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_paths_origin ON shortest_paths(origin_node);
CREATE INDEX IF NOT EXISTS idx_paths_dest   ON shortest_paths(dest_node);

-- =============================================================================
-- Table: graph_metrics
-- Graph-level statistics
-- =============================================================================
CREATE TABLE IF NOT EXISTS graph_metrics (
    id                          BIGSERIAL PRIMARY KEY,
    num_nodes                   BIGINT,
    num_edges                   BIGINT,
    num_components              BIGINT,
    largest_component_size      BIGINT,
    largest_component_fraction  DOUBLE PRECISION,
    avg_degree                  DOUBLE PRECISION,
    max_degree                  INT,
    avg_in_degree               DOUBLE PRECISION,
    avg_out_degree              DOUBLE PRECISION,
    density                     DOUBLE PRECISION,
    is_strongly_connected       BOOLEAN,
    created_at                  TIMESTAMPTZ DEFAULT NOW()
);

-- =============================================================================
-- Table: road_clusters
-- Road network community/cluster assignments
-- =============================================================================
CREATE TABLE IF NOT EXISTS road_clusters (
    id           BIGSERIAL PRIMARY KEY,
    node_id      BIGINT NOT NULL,
    cluster_id   INT,
    cluster_size INT,
    centroid_lon DOUBLE PRECISION,
    centroid_lat DOUBLE PRECISION,
    geom         GEOMETRY(POINT, 4326),
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_clusters_node_id    ON road_clusters(node_id);
CREATE INDEX IF NOT EXISTS idx_clusters_cluster_id ON road_clusters(cluster_id);
CREATE INDEX IF NOT EXISTS idx_clusters_geom       ON road_clusters USING GIST(geom);

-- =============================================================================
-- Trigger: auto-populate geometry from WKT
-- =============================================================================
CREATE OR REPLACE FUNCTION road_segments_populate_geom()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.geom_wkt IS NOT NULL AND NEW.geom IS NULL THEN
        NEW.geom = ST_GeomFromText(NEW.geom_wkt, 4326);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_road_segments_geom ON road_segments;
CREATE TRIGGER trg_road_segments_geom
    BEFORE INSERT OR UPDATE ON road_segments
    FOR EACH ROW EXECUTE FUNCTION road_segments_populate_geom();

-- Trigger: auto-populate point geometry from lon/lat for centrality
CREATE OR REPLACE FUNCTION node_centrality_populate_geom()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.centroid_lon IS NOT NULL AND NEW.centroid_lat IS NOT NULL THEN
        NEW.geom = ST_SetSRID(ST_MakePoint(NEW.centroid_lon, NEW.centroid_lat), 4326);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_centrality_geom ON node_centrality;
CREATE TRIGGER trg_centrality_geom
    BEFORE INSERT OR UPDATE ON node_centrality
    FOR EACH ROW EXECUTE FUNCTION node_centrality_populate_geom();

-- Trigger: grid cell polygon
CREATE OR REPLACE FUNCTION road_grid_populate_geom()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.cell_lon IS NOT NULL AND NEW.cell_lat IS NOT NULL THEN
        NEW.cell_geom = ST_MakeEnvelope(
            NEW.cell_lon, NEW.cell_lat,
            NEW.cell_lon + 0.5, NEW.cell_lat + 0.5, 4326
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_grid_geom ON road_grid_stats;
CREATE TRIGGER trg_grid_geom
    BEFORE INSERT OR UPDATE ON road_grid_stats
    FOR EACH ROW EXECUTE FUNCTION road_grid_populate_geom();

-- =============================================================================
-- Views for Superset dashboards
-- =============================================================================

CREATE OR REPLACE VIEW v_road_summary AS
SELECT
    road_class,
    road_class_name,
    COUNT(*) AS segment_count,
    ROUND(SUM(length_m)::NUMERIC / 1000, 2) AS total_km,
    ROUND(AVG(length_m)::NUMERIC, 2) AS avg_segment_m,
    ROUND(AVG(speed_kmh)::NUMERIC, 1) AS avg_speed_kmh,
    SUM(CASE WHEN oneway THEN 1 ELSE 0 END) AS oneway_segments,
    SUM(CASE WHEN bridge THEN 1 ELSE 0 END) AS bridges,
    SUM(CASE WHEN tunnel THEN 1 ELSE 0 END) AS tunnels
FROM road_segments
GROUP BY road_class, road_class_name
ORDER BY road_class;

CREATE OR REPLACE VIEW v_top_central_nodes AS
SELECT
    nc.node_id,
    nc.betweenness_centrality,
    nc.pagerank,
    nc.degree_centrality,
    nc.in_degree,
    nc.out_degree,
    nc.centroid_lon,
    nc.centroid_lat,
    nc.geom
FROM node_centrality nc
ORDER BY nc.betweenness_centrality DESC
LIMIT 10000;

CREATE OR REPLACE VIEW v_road_density_heatmap AS
SELECT
    cell_lon,
    cell_lat,
    road_count,
    ROUND(total_length_m::NUMERIC / 1000, 2) AS total_km,
    ROUND(road_density_km_per_km2::NUMERIC, 4) AS density,
    avg_speed_kmh,
    major_road_count,
    highway_type_diversity,
    cell_geom
FROM road_grid_stats
ORDER BY road_density_km_per_km2 DESC;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO osmuser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO osmuser;
GRANT ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA public TO osmuser;

-- Status message
DO $$
BEGIN
    RAISE NOTICE 'OSM Road Network database initialized successfully.';
    RAISE NOTICE 'Tables: road_segments, road_grid_stats, highway_type_summary,';
    RAISE NOTICE '        node_centrality, shortest_paths, graph_metrics, road_clusters';
    RAISE NOTICE 'Extensions: PostGIS, pgRouting, pg_trgm';
END $$;
