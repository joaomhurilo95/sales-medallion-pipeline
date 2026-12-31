# Airflow with Java 17 + PySpark, so each task can run a Spark job in local mode.
# On AWS the same DAG would submit the jobs to EMR instead (see README: "From local to EMR").
FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Delta Lake jars for PySpark's bundled Spark
RUN set -eux; JARS="$(python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')"; cd "$JARS"; \
    for url in \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar ; do \
      curl -fsSLO "$url"; \
    done

ENV PYTHONPATH=/opt/project/app
