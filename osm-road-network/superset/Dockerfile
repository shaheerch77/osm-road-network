# =============================================================================
# Apache Superset with PostGIS / GeoJSON visualization support
# =============================================================================
FROM apache/superset:4.1.0

USER root

# System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    libpq-dev \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Python dependencies for PostGIS + geospatial
RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.9 \
    geoalchemy2==0.14.3 \
    shapely==2.0.2 \
    geojson==3.1.0 \
    sqlalchemy==1.4.52 \
    flask-wtf==1.2.1

# Superset config
COPY superset_config.py /app/pythonpath/superset_config.py

# Dashboard import scripts
COPY init_superset.sh /app/init_superset.sh
RUN chmod +x /app/init_superset.sh

USER superset

# Initialize Superset DB, admin user, and dashboards
ENTRYPOINT ["/bin/bash", "/app/init_superset.sh"]
