# One image with all three engines, so they run on the same OS, libraries
# and CPU/memory limits:
#   flow-pipe  flow_runtime + stage plugins (from the plugins runtime image)
#   DuckDB     Python package
#   Spark      PySpark (pip; bundles Spark) on OpenJDK 21
# plus tpch-dbgen's build tools for generating data.
ARG PLUGINS_IMAGE=ghcr.io/hurdad/flow-pipe-stage-plugins-runtime:main
FROM ${PLUGINS_IMAGE}

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3 python3-venv openjdk-21-jre-headless \
      build-essential git ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

# HOME=/tmp: Spark and pip need a writable home under an arbitrary --user.
ENV PATH="/opt/venv/bin:/opt/flow-pipe/bin:${PATH}" \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    HOME=/tmp

# Hadoop's login needs an /etc/passwd entry for the running uid, or Spark fails
# with "invalid null input: name" (CI runs as uid 1001, which the image lacks).
# Same approach as Spark's own image: the entrypoint adds the entry at start.
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh && chmod 0666 /etc/passwd

# JAVA_HOME without hard-coding the architecture (amd64 / arm64).
RUN ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java
ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /workspace
COPY . /workspace

# The plugins image runs flow_runtime as its entrypoint and uid 65532;
# here the entrypoint only adds the passwd entry, then runs the command, and
# the caller picks the user (docker compose passes the host uid so data/ and
# results/ stay yours).
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["python", "-m", "runners.run_benchmark", "--help"]
