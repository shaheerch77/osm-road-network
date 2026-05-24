# =============================================================================
# Custom Spark image with Apache Sedona, OSM parsing libs, and PostGIS JDBC
# Base: Official Apache Spark 3.5.0 (Java 17 / Scala 2.12)
# JARs are resolved at runtime via spark.jars.packages — no wget needed
# =============================================================================
FROM apache/spark:3.5.0

USER root

# ---------------------------------------------------------------------------
# System dependencies
# ---------------------------------------------------------------------------
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    wget \
    python3-pip \
    python3-dev \
    osmium-tool \
    osmctools \
    && rm -rf /var/lib/apt/lists/*

# ---------------------------------------------------------------------------
# Python dependencies
# ---------------------------------------------------------------------------
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# ---------------------------------------------------------------------------
# Hadoop client config
# ---------------------------------------------------------------------------
RUN mkdir -p /opt/hadoop/etc/hadoop
COPY hadoop-conf/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY hadoop-conf/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml

# ---------------------------------------------------------------------------
# Spark configuration
# ---------------------------------------------------------------------------
COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# ---------------------------------------------------------------------------
# Application jobs and scripts
# ---------------------------------------------------------------------------
RUN mkdir -p /opt/spark/jobs /opt/spark/scripts /opt/spark/logs/pipeline /opt/spark/data
COPY jobs/ /opt/spark/jobs/
RUN chmod -R 755 /opt/spark/jobs/

WORKDIR /opt/spark

USER spark
