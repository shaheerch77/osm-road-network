FROM apache/spark:3.5.0

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl wget python3-pip python3-dev osmium-tool osmctools postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

RUN mkdir -p /opt/hadoop/etc/hadoop
COPY hadoop-conf/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY hadoop-conf/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

RUN mkdir -p /opt/spark/jobs /opt/spark/logs/pipeline /opt/spark/data /osm-input /osm-output \
    && mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars \
    && chmod -R 777 /home/spark/.ivy2 /opt/spark/logs /osm-input /osm-output

COPY jobs/ /opt/spark/jobs/
COPY generate_sample_data.py /opt/spark/sample-data/generate_sample_data.py
RUN chmod -R 755 /opt/spark/jobs/

# Download JARs at build time so no internet needed at runtime
RUN cd /opt/spark/jars && \
wget -q "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar"

# Create fake cdm-core to satisfy Sedona's POM dependency
RUN mkdir -p /home/spark/.ivy2/cache/edu.ucar/cdm-core/jars \
             /home/spark/.ivy2/local/edu.ucar/cdm-core/5.4.2/jars \
             /home/spark/.m2/repository/edu/ucar/cdm-core/5.4.2 && \
    printf 'PK\x05\x06\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00' \
        > /home/spark/.ivy2/cache/edu.ucar/cdm-core/jars/cdm-core-5.4.2.jar && \
    cp /home/spark/.ivy2/cache/edu.ucar/cdm-core/jars/cdm-core-5.4.2.jar \
       /home/spark/.ivy2/local/edu.ucar/cdm-core/5.4.2/jars/cdm-core.jar && \
    cp /home/spark/.ivy2/cache/edu.ucar/cdm-core/jars/cdm-core-5.4.2.jar \
       /home/spark/.m2/repository/edu/ucar/cdm-core/5.4.2/cdm-core-5.4.2.jar && \
    chmod -R 777 /home/spark/.ivy2 /home/spark/.m2

WORKDIR /opt/spark
USER spark