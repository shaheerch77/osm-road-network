#!/usr/bin/env python3
"""
=============================================================================
Sample Data Generator
=============================================================================
Generates a synthetic OSM XML (OSC) file for the Greater London area
that can be processed without downloading the real Planet PBF.

Also generates direct Parquet files for testing Spark jobs without OSM parsing.

Usage:
    python3 generate_sample_data.py [--output-dir /osm-input] [--region london]
    
Available regions: london, newyork, berlin, tokyo, sydney
=============================================================================
"""

import argparse
import os
import random
import math
import json
from pathlib import Path
from datetime import datetime

try:
    import pandas as pd
    import numpy as np
    from shapely.geometry import LineString, Point
    import geopandas as gpd
    HAS_GEO = True
except ImportError:
    HAS_GEO = False
    print("Note: geopandas not installed. Generating OSM XML only.")

# ---------------------------------------------------------------------------
# Region bounding boxes
# ---------------------------------------------------------------------------
REGIONS = {
    "london": {
        "name": "Greater London, UK",
        "bbox": (-0.5, 51.2, 0.5, 51.7),
        "center": (-0.09, 51.505),
        "road_density": 1.2,   # higher = more roads
    },
    "newyork": {
        "name": "New York City, USA",
        "bbox": (-74.3, 40.4, -73.6, 40.9),
        "center": (-74.0, 40.7),
        "road_density": 1.5,
    },
    "berlin": {
        "name": "Berlin, Germany",
        "bbox": (13.0, 52.3, 13.8, 52.7),
        "center": (13.4, 52.52),
        "road_density": 1.0,
    },
    "tokyo": {
        "name": "Tokyo, Japan",
        "bbox": (139.4, 35.5, 140.0, 35.9),
        "center": (139.69, 35.68),
        "road_density": 2.0,
    },
    "sydney": {
        "name": "Sydney, Australia",
        "bbox": (150.6, -34.1, 151.4, -33.6),
        "center": (151.21, -33.87),
        "road_density": 0.8,
    },
}

HIGHWAY_TYPES = [
    ("motorway",      0.02,  110, 1),
    ("trunk",         0.03,  90,  1),
    ("primary",       0.08,  70,  2),
    ("secondary",     0.12,  60,  2),
    ("tertiary",      0.15,  50,  3),
    ("residential",   0.35,  30,  4),
    ("unclassified",  0.15,  40,  4),
    ("service",       0.10,  20,  5),
]

STREET_NAMES = [
    "High Street", "Main Road", "Church Lane", "Park Avenue", "Station Road",
    "Victoria Street", "King's Road", "Queen Street", "Bridge Road", "Market Street",
    "Oxford Street", "Regent Street", "Baker Street", "Bond Street", "Fleet Street",
    "Whitechapel Road", "Borough High Street", "Embankment", "Strand", "Holborn",
    "Broadway", "5th Avenue", "Madison Avenue", "Park Avenue", "Lexington Avenue",
    "Unter den Linden", "Kurfürstendamm", "Potsdamer Platz",
    "Shinjuku-dori", "Omotesando", "Shibuya-dori",
    "George Street", "Pitt Street", "King Street",
]


def haversine(lon1, lat1, lon2, lat2):
    R = 6371000
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dl/2)**2
    return R * 2 * math.asin(math.sqrt(a))


def generate_road_network(region: dict, n_roads: int = 5000, seed: int = 42):
    """Generate synthetic road network as list of way dicts."""
    rng = random.Random(seed)
    np_rng = None
    if HAS_GEO:
        np_rng = np.random.default_rng(seed)

    bbox = region["bbox"]
    min_lon, min_lat, max_lon, max_lat = bbox
    lon_span = max_lon - min_lon
    lat_span = max_lat - min_lat

    ways = []
    nodes = {}
    node_id_counter = 1_000_000
    way_id_counter = 1_000

    # Grid-based major roads (primary + secondary form a grid pattern)
    grid_spacing_lon = lon_span / 20
    grid_spacing_lat = lat_span / 15

    for i in range(21):
        lon = min_lon + i * grid_spacing_lon
        for hw_type, hw_speed in [("primary", 70), ("secondary", 60)]:
            # N-S road
            start_node = node_id_counter
            node_id_counter += 1
            nodes[start_node] = (lon + rng.gauss(0, 0.001), min_lat)

            end_node = node_id_counter
            node_id_counter += 1
            nodes[end_node] = (lon + rng.gauss(0, 0.001), max_lat)

            mid_node = node_id_counter
            node_id_counter += 1
            nodes[mid_node] = (lon + rng.gauss(0, 0.002), (min_lat + max_lat)/2)

            length_m = haversine(lon, min_lat, lon, max_lat)
            ways.append({
                "way_id": way_id_counter,
                "highway": hw_type,
                "road_class": 2, "road_class_name": "arterial",
                "name": rng.choice(STREET_NAMES),
                "name_en": "", "ref": f"A{way_id_counter % 999}",
                "maxspeed": str(hw_speed), "lanes": "2", "surface": "asphalt",
                "oneway": False, "oneway_reverse": False,
                "bridge": False, "tunnel": False, "access": "",
                "from_node": start_node, "to_node": end_node,
                "node_count": 3,
                "length_m": round(length_m, 2),
                "centroid_lon": lon, "centroid_lat": (min_lat + max_lat)/2,
                "bbox_minx": lon-0.01, "bbox_miny": min_lat,
                "bbox_maxx": lon+0.01, "bbox_maxy": max_lat,
                "wkt_geometry": f"LINESTRING({lon} {min_lat}, {lon} {(min_lat+max_lat)/2}, {lon} {max_lat})",
            })
            way_id_counter += 1
            if len(ways) >= n_roads:
                break

    # Random local roads
    while len(ways) < n_roads:
        hw_type, prob, speed, cls = rng.choices(HIGHWAY_TYPES,
            weights=[h[1] for h in HIGHWAY_TYPES])[0]

        # Random start point
        x0 = min_lon + rng.random() * lon_span
        y0 = min_lat + rng.random() * lat_span

        # Road length and direction
        length_deg = rng.uniform(0.001, 0.03) * (0.5 if cls >= 4 else 1.5)
        angle = rng.uniform(0, 2 * math.pi)
        dx = math.cos(angle) * length_deg
        dy = math.sin(angle) * length_deg * 0.5  # roads mostly horizontal

        x1, y1 = x0 + dx, y0 + dy

        # Clamp to bbox
        x1 = max(min_lon, min(max_lon, x1))
        y1 = max(min_lat, min(max_lat, y1))

        n_points = rng.randint(2, 6)
        coords = [(x0, y0)]
        for j in range(1, n_points - 1):
            t = j / (n_points - 1)
            coords.append((
                x0 + dx * t + rng.gauss(0, 0.0005),
                y0 + dy * t + rng.gauss(0, 0.0003),
            ))
        coords.append((x1, y1))

        length_m = sum(haversine(coords[i][0], coords[i][1],
                                  coords[i+1][0], coords[i+1][1])
                       for i in range(len(coords)-1))

        if length_m < 5:
            continue

        # Collect node IDs
        node_ids = []
        for lon, lat in coords:
            nodes[node_id_counter] = (lon, lat)
            node_ids.append(node_id_counter)
            node_id_counter += 1

        cx = sum(c[0] for c in coords) / len(coords)
        cy = sum(c[1] for c in coords) / len(coords)

        wkt_coords = ", ".join(f"{c[0]:.6f} {c[1]:.6f}" for c in coords)
        oneway = hw_type in ("motorway", "trunk") or rng.random() < 0.15

        class_names = ["freeway_expressway", "arterial", "collector", "local", "service_unpaved", "non_motorized"]

        ways.append({
            "way_id": way_id_counter,
            "highway": hw_type,
            "road_class": cls,
            "road_class_name": class_names[cls-1],
            "name": rng.choice(STREET_NAMES) if rng.random() < 0.7 else "",
            "name_en": "",
            "ref": f"B{way_id_counter % 9999}" if cls <= 2 else "",
            "maxspeed": str(speed),
            "lanes": str(rng.choice([1,2,2,2,3,4]) if cls <= 2 else rng.choice([1,2,2])),
            "surface": rng.choices(
                ["asphalt","asphalt","asphalt","concrete","gravel","unpaved"],
                weights=[0.6,0.1,0.1,0.1,0.05,0.05]
            )[0],
            "oneway": oneway,
            "oneway_reverse": False,
            "bridge": rng.random() < 0.02,
            "tunnel": rng.random() < 0.01,
            "access": "",
            "from_node": node_ids[0],
            "to_node": node_ids[-1],
            "node_count": len(node_ids),
            "length_m": round(length_m, 2),
            "centroid_lon": round(cx, 6),
            "centroid_lat": round(cy, 6),
            "bbox_minx": min(c[0] for c in coords),
            "bbox_miny": min(c[1] for c in coords),
            "bbox_maxx": max(c[0] for c in coords),
            "bbox_maxy": max(c[1] for c in coords),
            "wkt_geometry": f"LINESTRING({wkt_coords})",
        })
        way_id_counter += 1

    return ways, nodes


def write_osm_xml(ways: list, nodes: dict, output_path: str, region_name: str):
    """Write synthetic OSM XML file."""
    print(f"Writing OSM XML to {output_path}...")

    with open(output_path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<osm version="0.6" generator="osm-road-network-sample-generator">\n')
        f.write(f'  <!-- Sample OSM data for {region_name} -->\n')
        f.write(f'  <!-- Generated: {datetime.now().isoformat()} -->\n')
        f.write(f'  <!-- {len(ways):,} ways, {len(nodes):,} nodes -->\n\n')

        # Write nodes
        for node_id, (lon, lat) in nodes.items():
            f.write(f'  <node id="{node_id}" lat="{lat:.7f}" lon="{lon:.7f}" '
                    f'version="1" timestamp="2024-01-01T00:00:00Z"/>\n')

        f.write('\n')

        # Write ways
        for w in ways:
            f.write(f'  <way id="{w["way_id"]}" version="1" timestamp="2024-01-01T00:00:00Z">\n')
            # Minimal node refs (from/to)
            f.write(f'    <nd ref="{w["from_node"]}"/>\n')
            if w["node_count"] > 2:
                mid = (w["from_node"] + w["to_node"]) // 2
                if mid in nodes:
                    f.write(f'    <nd ref="{mid}"/>\n')
            f.write(f'    <nd ref="{w["to_node"]}"/>\n')

            # Tags
            f.write(f'    <tag k="highway" v="{w["highway"]}"/>\n')
            if w["name"]:
                f.write(f'    <tag k="name" v="{w["name"]}"/>\n')
            if w["ref"]:
                f.write(f'    <tag k="ref" v="{w["ref"]}"/>\n')
            if w["maxspeed"]:
                f.write(f'    <tag k="maxspeed" v="{w["maxspeed"]}"/>\n')
            if w["lanes"]:
                f.write(f'    <tag k="lanes" v="{w["lanes"]}"/>\n')
            if w["surface"]:
                f.write(f'    <tag k="surface" v="{w["surface"]}"/>\n')
            if w["oneway"]:
                f.write(f'    <tag k="oneway" v="yes"/>\n')
            if w["bridge"]:
                f.write(f'    <tag k="bridge" v="yes"/>\n')
            if w["tunnel"]:
                f.write(f'    <tag k="tunnel" v="yes"/>\n')
            f.write('  </way>\n')

        f.write('</osm>\n')

    size_mb = os.path.getsize(output_path) / 1_048_576
    print(f"  ✓ OSM XML: {output_path} ({size_mb:.1f} MB)")


def write_parquet(ways: list, nodes: dict, output_dir: str):
    """Write Parquet files directly (bypasses OSM parsing for fast testing)."""
    if not HAS_GEO:
        print("Skipping Parquet output (geopandas not installed)")
        return

    roads_dir = os.path.join(output_dir, "roads")
    nodes_dir = os.path.join(output_dir, "nodes")
    os.makedirs(roads_dir, exist_ok=True)
    os.makedirs(nodes_dir, exist_ok=True)

    ways_df = pd.DataFrame(ways)
    ways_df["speed_kmh"] = ways_df["maxspeed"].apply(
        lambda x: float(x) if str(x).isdigit() else 50.0
    )
    ways_df["travel_time_s"] = (ways_df["length_m"] / 1000.0) / ways_df["speed_kmh"] * 3600.0
    ways_df["lanes_int"] = ways_df["lanes"].apply(
        lambda x: int(x) if str(x).isdigit() else 2
    )
    ways_df["functional_class"] = ways_df["road_class"].map({
        1: "freeway", 2: "arterial", 3: "collector",
        4: "local", 5: "service", 6: "non_motorized"
    })
    ways_df["lon_band"] = ((ways_df["centroid_lon"] + 180) // 10).astype(int)

    for rc in ways_df["road_class"].unique():
        class_df = ways_df[ways_df["road_class"] == rc]
        class_dir = os.path.join(roads_dir, f"road_class={rc}")
        os.makedirs(class_dir, exist_ok=True)
        class_df.to_parquet(
            os.path.join(class_dir, "part-0.parquet"),
            index=False, engine="pyarrow"
        )

    print(f"  ✓ Road Parquet: {roads_dir} ({len(ways_df):,} segments)")

    nodes_df = pd.DataFrame(
        [(nid, lon, lat) for nid, (lon, lat) in nodes.items()],
        columns=["node_id", "lon", "lat"]
    )
    nodes_df.to_parquet(os.path.join(nodes_dir, "part-0.parquet"),
                        index=False, engine="pyarrow")
    print(f"  ✓ Node Parquet: {nodes_dir} ({len(nodes_df):,} nodes)")


def write_metadata(ways: list, output_dir: str, region: dict):
    """Write metadata JSON."""
    from collections import Counter
    class_counts = Counter(w["road_class_name"] for w in ways)
    meta = {
        "region": region["name"],
        "total_ways": len(ways),
        "road_classes": dict(class_counts),
        "generated_at": datetime.now().isoformat(),
        "bbox": region["bbox"],
        "note": "SYNTHETIC SAMPLE DATA - for testing only",
    }
    meta_path = os.path.join(output_dir, "metadata.json")
    with open(meta_path, "w") as f:
        json.dump(meta, f, indent=2)
    print(f"  ✓ Metadata: {meta_path}")


def main():
    parser = argparse.ArgumentParser(description="Generate sample OSM road data")
    parser.add_argument("--output-dir", default="/osm-input",
                        help="Output directory (default: /osm-input)")
    parser.add_argument("--region",  default="london",
                        choices=list(REGIONS.keys()),
                        help="City/region to simulate")
    parser.add_argument("--n-roads", type=int, default=10_000,
                        help="Number of road segments to generate")
    parser.add_argument("--format", choices=["xml", "parquet", "both"],
                        default="both", help="Output format")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)

    region = REGIONS[args.region]
    print(f"\n{'='*60}")
    print(f"Generating sample OSM road network")
    print(f"  Region:  {region['name']}")
    print(f"  Roads:   {args.n_roads:,}")
    print(f"  Output:  {args.output_dir}")
    print(f"{'='*60}\n")

    ways, nodes = generate_road_network(region, n_roads=args.n_roads)
    print(f"Generated {len(ways):,} roads, {len(nodes):,} nodes")

    if args.format in ("xml", "both"):
        xml_path = os.path.join(args.output_dir, "input.osm")
        write_osm_xml(ways, nodes, xml_path, region["name"])
        # Also write a stub PBF indicator
        with open(os.path.join(args.output_dir, "USE_OSM_XML_NOT_PBF.txt"), "w") as f:
            f.write("Use input.osm (XML) instead of .pbf for testing.\n")
            f.write("For real data, download from: https://download.geofabrik.de/\n")

    if args.format in ("parquet", "both"):
        parquet_dir = os.path.join(args.output_dir, "..", "osm-output", "raw")
        os.makedirs(parquet_dir, exist_ok=True)
        write_parquet(ways, nodes, parquet_dir)

    write_metadata(ways, args.output_dir, region)

    print(f"\n{'='*60}")
    print("Sample data generation complete!")
    print(f"\nTo use with Spark jobs:")
    print(f"  Job 1 input:  {args.output_dir}/input.osm")
    print(f"  Job 2 input:  /osm-output/raw (Parquet, if --format=parquet)")
    print(f"\nFor real OSM data:")
    print(f"  Download from https://download.geofabrik.de/")
    print(f"  e.g. https://download.geofabrik.de/europe/great-britain-latest.osm.pbf")
    print(f"  Place in: {args.output_dir}/input.osm.pbf")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
