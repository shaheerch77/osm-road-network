
FROM apache/superset:latest
USER root
RUN curl https://bootstrap.pypa.io/get-pip.py | /app/.venv/bin/python && \
    /app/.venv/bin/python -m pip install psycopg2-binary
USER superset
 