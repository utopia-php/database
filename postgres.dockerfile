FROM postgres:19@sha256:063f4a764cad949f953a00cc1495682c3f4cffdf8412b2c9270984041e274027

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        postgresql-16-postgis-3 \
        postgresql-16-postgis-3-scripts \
        postgresql-16-pgvector \
    && rm -rf /var/lib/apt/lists/* 