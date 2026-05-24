#!/bin/bash
# =============================================================================
# Superset Initialization Script
# Runs on container start: initializes DB, creates admin, adds PostGIS datasource
# =============================================================================
set -e

echo "=========================================="
echo "Initializing Apache Superset..."
echo "=========================================="

# Wait for PostGIS to be ready
echo "Waiting for PostGIS..."
until python3 -c "
import psycopg2, sys
try:
    conn = psycopg2.connect('postgresql://osmuser:osmpassword@postgis:5432/osmdb')
    conn.close()
    sys.exit(0)
except Exception as e:
    sys.exit(1)
" 2>/dev/null; do
  echo "  PostGIS not ready, retrying in 3s..."
  sleep 3
done
echo "  PostGIS is ready!"

# Initialize Superset metadata DB
echo "Initializing Superset DB..."
superset db upgrade

# Create admin user (idempotent)
echo "Creating admin user..."
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@osm-analysis.local \
    --password admin123 2>/dev/null || echo "Admin user already exists"

# Initialize roles
echo "Initializing roles..."
superset init

# Import database connection (PostGIS)
echo "Importing PostGIS database connection..."
python3 << 'PYTHON'
import os, sys, time
sys.path.insert(0, '/app/pythonpath')

from superset import create_app
from superset.extensions import db as superset_db

app = create_app()

with app.app_context():
    from superset.models.core import Database
    from sqlalchemy.exc import IntegrityError

    db_name = "OSM PostGIS"
    existing = superset_db.session.query(Database).filter_by(database_name=db_name).first()

    if not existing:
        db_conn = Database(
            database_name=db_name,
            sqlalchemy_uri="postgresql+psycopg2://osmuser:osmpassword@postgis:5432/osmdb",
            extra='{"metadata_params":{},"engine_params":{},"metadata_cache_timeout":{},"schemas_allowed_for_file_upload":[]}',
            expose_in_sqllab=True,
            allow_run_async=False,
            allow_ctas=True,
            allow_cvas=True,
            allow_dml=True,
            force_ctas_schema=None,
        )
        superset_db.session.add(db_conn)
        superset_db.session.commit()
        print(f"  Created database connection: {db_name}")
    else:
        print(f"  Database connection already exists: {db_name}")
PYTHON

echo ""
echo "=========================================="
echo "Superset ready!"
echo "  URL:      http://localhost:8088"
echo "  Username: admin"
echo "  Password: admin123"
echo "=========================================="
echo ""

# Start Superset server
exec gunicorn \
    --bind "0.0.0.0:8088" \
    --access-logfile '-' \
    --error-logfile '-' \
    --workers 4 \
    --worker-class gthread \
    --threads 4 \
    --timeout 300 \
    --keep-alive 5 \
    --max-requests 1000 \
    --max-requests-jitter 200 \
    "superset.app:create_app()"
