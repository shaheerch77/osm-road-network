FROM postgis/postgis:latest

RUN apt-get update && apt-get install -y --no-install-recommends \
    postgresql-15-pgrouting \
    && rm -rf /var/lib/apt/lists/*
