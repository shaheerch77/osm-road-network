"""
=============================================================================
Apache Superset Configuration - OSM Road Network Analysis
=============================================================================
"""

import os
from datetime import timedelta

# ---------------------------------------------------------------------------
# Core security
# ---------------------------------------------------------------------------
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "osm_superset_secret_key_CHANGE_IN_PROD")
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = []
WTF_CSRF_TIME_LIMIT = 60 * 60 * 24 * 365

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg2://osmuser:osmpassword@postgis:5432/osmdb"
)
SQLALCHEMY_TRACK_MODIFICATIONS = False

# ---------------------------------------------------------------------------
# Feature flags
# ---------------------------------------------------------------------------
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "DASHBOARD_NATIVE_FILTERS_SET": True,
    "ALERT_REPORTS": True,
    "DRILL_TO_DETAIL": True,
    "GLOBAL_ASYNC_QUERIES": False,
    "EMBEDDABLE_CHARTS": True,
    "CHART_PLUGINS_EXPERIMENTAL": True,
}

# ---------------------------------------------------------------------------
# Cache (in-memory for development; use Redis in production)
# ---------------------------------------------------------------------------
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}

DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 3600,
}

# ---------------------------------------------------------------------------
# Row limits
# ---------------------------------------------------------------------------
ROW_LIMIT = 100_000
VIZ_ROW_LIMIT = 100_000
SAMPLES_ROW_LIMIT = 1_000

# ---------------------------------------------------------------------------
# Map tiles (using free OSM tiles)
# ---------------------------------------------------------------------------
MAPBOX_API_KEY = os.environ.get("MAPBOX_API_KEY", "")

# Default map style (no Mapbox key needed for OSM)
DEFAULT_MAP_STYLE = "https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"

# ---------------------------------------------------------------------------
# Auth settings (simple admin for development)
# ---------------------------------------------------------------------------
AUTH_TYPE = 1  # AUTH_DB
AUTH_USER_REGISTRATION = False
AUTH_USER_REGISTRATION_ROLE = "Gamma"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
ENABLE_TIME_ROTATE = False
TIME_ROTATE_LOG_LEVEL = "DEBUG"
FILENAME = "/app/superset_home/superset.log"
ROLLOVER = "midnight"
INTERVAL = 1
BACKUP_COUNT = 30

# ---------------------------------------------------------------------------
# Allowed domains (add your production domain here)
# ---------------------------------------------------------------------------
TALISMAN_ENABLED = False  # Disable for development (enable in production)

# Enable geospatial chart types
EXTRA_CATEGORICAL_COLOR_SCHEMES = []
EXTRA_SEQUENTIAL_COLOR_SCHEMES = []

# Allow large queries for geospatial data
SUPERSET_WEBSERVER_TIMEOUT = 600
SUPERSET_DASHBOARD_POSITION_DATA_LIMIT = 65535
