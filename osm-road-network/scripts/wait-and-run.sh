#!/bin/bash
# Wait for all services then run the pipeline
# Used by the 'pipeline' Docker service

echo "Pipeline container starting..."
echo "Waiting 30s for services to initialize..."
sleep 30

exec /bin/bash /scripts/run_pipeline.sh \
    --sample \
    --region "${OSM_REGION:-london}" \
    "$@"
