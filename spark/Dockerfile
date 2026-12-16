FROM apache/spark:3.5.10-java17-python3

USER root

RUN apt-get update && apt-get install -y --no-install-recommends curl \
        && rm -rf /var/lib/apt/lists/* \
        && curl -fsSL -o /opt/spark/jars/postgresql-42.7.7.jar \
           https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
        && pip3 install --no-cache-dir pandas pyarrow psutil \
        && mkdir -p /opt/spark/spark-events \
        && chown -R spark:spark /opt/spark/spark-events


USER spark