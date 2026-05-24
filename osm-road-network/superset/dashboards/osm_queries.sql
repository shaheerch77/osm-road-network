-- =============================================================================
-- Superset Dashboard Queries - OSM Road Network Analysis
-- Import these as Saved Queries in Superset SQL Lab, then create charts
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Query 1: Road Network Summary by Class
-- Chart type: Bar Chart
-- ---------------------------------------------------------------------------
SELECT
    road_class_name                              AS "Road Class",
    COUNT(*)                                     AS "Segments",
    ROUND(SUM(length_m) / 1000.0, 1)            AS "Total Length (km)",
    ROUND(AVG(speed_kmh), 1)                     AS "Avg Speed (km/h)",
    SUM(CASE WHEN oneway THEN 1 ELSE 0 END)      AS "One-way Count",
    SUM(CASE WHEN bridge THEN 1 ELSE 0 END)      AS "Bridges",
    SUM(CASE WHEN tunnel THEN 1 ELSE 0 END)      AS "Tunnels"
FROM road_segments
GROUP BY road_class_name, road_class
ORDER BY road_class;


-- ---------------------------------------------------------------------------
-- Query 2: Top 20 Most Central Road Intersections
-- Chart type: Table (or Scatter on lat/lon)
-- ---------------------------------------------------------------------------
SELECT
    nc.node_id                                          AS "Node ID",
    ROUND(nc.betweenness_centrality::NUMERIC, 6)        AS "Betweenness Centrality",
    ROUND(nc.pagerank::NUMERIC, 8)                      AS "PageRank",
    nc.in_degree                                        AS "Incoming Roads",
    nc.out_degree                                       AS "Outgoing Roads",
    ROUND(nc.centroid_lon::NUMERIC, 5)                  AS "Longitude",
    ROUND(nc.centroid_lat::NUMERIC, 5)                  AS "Latitude"
FROM node_centrality nc
ORDER BY nc.betweenness_centrality DESC
LIMIT 20;


-- ---------------------------------------------------------------------------
-- Query 3: Road Density Grid (Top Dense Cells)
-- Chart type: Heatmap or Table
-- ---------------------------------------------------------------------------
SELECT
    ROUND(cell_lon::NUMERIC, 1)                         AS "Cell Longitude",
    ROUND(cell_lat::NUMERIC, 1)                         AS "Cell Latitude",
    road_count                                          AS "Road Segments",
    ROUND(total_length_m::NUMERIC / 1000, 2)            AS "Total Road Length (km)",
    ROUND(road_density_km_per_km2::NUMERIC, 4)          AS "Road Density (km/km²)",
    ROUND(avg_speed_kmh::NUMERIC, 1)                    AS "Avg Speed (km/h)",
    major_road_count                                    AS "Major Roads",
    highway_type_diversity                              AS "Highway Diversity"
FROM road_grid_stats
WHERE road_count > 5
ORDER BY road_density_km_per_km2 DESC
LIMIT 100;


-- ---------------------------------------------------------------------------
-- Query 4: Highway Type Distribution (Pie Chart)
-- Chart type: Pie
-- ---------------------------------------------------------------------------
SELECT
    highway                                             AS "Highway Type",
    segment_count                                       AS "Count",
    ROUND(total_km::NUMERIC, 1)                         AS "Total km",
    ROUND((segment_count::FLOAT / SUM(segment_count) OVER () * 100)::NUMERIC, 2)
                                                        AS "% of Network"
FROM highway_type_summary
ORDER BY segment_count DESC;


-- ---------------------------------------------------------------------------
-- Query 5: Shortest Path Statistics
-- Chart type: Histogram (travel_time_min)
-- ---------------------------------------------------------------------------
SELECT
    path_id                                             AS "Path #",
    ROUND(travel_time_min::NUMERIC, 2)                  AS "Travel Time (min)",
    ROUND(distance_km::NUMERIC, 3)                      AS "Distance (km)",
    num_hops                                            AS "Road Segments Used",
    ROUND((distance_km / NULLIF(travel_time_min, 0) * 60)::NUMERIC, 1)
                                                        AS "Avg Speed (km/h)"
FROM shortest_paths
ORDER BY travel_time_min;


-- ---------------------------------------------------------------------------
-- Query 6: Graph Metrics Overview
-- Chart type: Big Number (one per metric)
-- ---------------------------------------------------------------------------
SELECT
    num_nodes                                           AS "Total Intersections",
    num_edges                                           AS "Total Road Edges",
    num_components                                      AS "Connected Components",
    largest_component_size                              AS "Largest Component Nodes",
    ROUND((largest_component_fraction * 100)::NUMERIC, 1)
                                                        AS "Network Coverage (%)",
    ROUND(avg_degree::NUMERIC, 2)                       AS "Avg Intersection Degree",
    max_degree                                          AS "Max Intersection Degree",
    ROUND(density::NUMERIC, 6)                          AS "Graph Density"
FROM graph_metrics
ORDER BY created_at DESC
LIMIT 1;


-- ---------------------------------------------------------------------------
-- Query 7: Road Cluster Distribution
-- Chart type: Histogram / Bar Chart
-- ---------------------------------------------------------------------------
SELECT
    cluster_id                                          AS "Cluster ID",
    COUNT(*)                                            AS "Nodes in Cluster",
    cluster_size                                        AS "Cluster Size",
    ROUND(AVG(centroid_lon)::NUMERIC, 4)                AS "Centroid Lon",
    ROUND(AVG(centroid_lat)::NUMERIC, 4)                AS "Centroid Lat"
FROM road_clusters
GROUP BY cluster_id, cluster_size
ORDER BY cluster_size DESC
LIMIT 50;


-- ---------------------------------------------------------------------------
-- Query 8: Surface Type Distribution
-- Chart type: Donut
-- ---------------------------------------------------------------------------
SELECT
    COALESCE(NULLIF(surface, ''), 'unknown')            AS "Surface Type",
    COUNT(*)                                            AS "Segment Count",
    ROUND(SUM(length_m) / 1000.0, 1)                   AS "Length (km)"
FROM road_segments
GROUP BY surface
ORDER BY "Segment Count" DESC;


-- ---------------------------------------------------------------------------
-- Query 9: Speed Distribution by Road Class (Box plot data)
-- Chart type: Box Plot
-- ---------------------------------------------------------------------------
SELECT
    road_class_name                                     AS "Road Class",
    ROUND(MIN(speed_kmh)::NUMERIC, 1)                   AS "Min Speed",
    ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY speed_kmh)::NUMERIC, 1)
                                                        AS "Q1 Speed",
    ROUND(PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY speed_kmh)::NUMERIC, 1)
                                                        AS "Median Speed",
    ROUND(AVG(speed_kmh)::NUMERIC, 1)                   AS "Mean Speed",
    ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY speed_kmh)::NUMERIC, 1)
                                                        AS "Q3 Speed",
    ROUND(MAX(speed_kmh)::NUMERIC, 1)                   AS "Max Speed"
FROM road_segments
WHERE speed_kmh > 0
GROUP BY road_class_name, road_class
ORDER BY road_class;


-- ---------------------------------------------------------------------------
-- Query 10: One-way vs Two-way roads by class
-- Chart type: Stacked Bar
-- ---------------------------------------------------------------------------
SELECT
    road_class_name                                     AS "Road Class",
    SUM(CASE WHEN oneway THEN 1 ELSE 0 END)             AS "One-way",
    SUM(CASE WHEN NOT oneway THEN 1 ELSE 0 END)         AS "Two-way",
    ROUND(
        (SUM(CASE WHEN oneway THEN 1 ELSE 0 END)::FLOAT / COUNT(*) * 100)::NUMERIC, 1
    )                                                   AS "% One-way"
FROM road_segments
GROUP BY road_class_name, road_class
ORDER BY road_class;
