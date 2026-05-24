#!/bin/bash
echo "Pipeline container starting..."

echo "Waiting for HDFS NameNode..."
until curl -sf http://namenode:9870 > /dev/null 2>&1; do
    echo "  NameNode not ready yet, waiting 10s..."
    sleep 10
done
echo "NameNode is up!"

echo "Waiting for Spark Master..."
until curl -sf http://spark-master:8080 > /dev/null 2>&1; do
    echo "  Spark Master not ready yet, waiting 10s..."
    sleep 10
done
echo "Spark Master is up!"

echo "Waiting for PostGIS..."
until pg_isready -h postgis -p 5432 -U osmuser -d osmdb > /dev/null 2>&1; do
    echo "  PostGIS not ready yet, waiting 10s..."
    sleep 10
done
echo "PostGIS is up!"

echo "All services ready. Starting pipeline..."
exec /bin/bash /scripts/run_pipeline.sh \
    --sample \
    --skip-parse \
    --skip-index \
    --skip-graph \
    --region "${OSM_REGION:-london}" \
    "$@"