# "EMR local": local image that mirrors the Spark runtime of Amazon EMR 7.x
# (Spark 3.5, Java 17, Delta Lake 3.2) so jobs can be developed
# and tested on a laptop with the same versions they would run with on EMR.
#
# Build:  docker build -t sales-pipeline/emr-local app/docker/emr-local
# Use:    make shell   |   make test   |   make run JOB=raw_to_bronze ENTITY=orders
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ARG DELTA_VERSION=3.2.1

# Delta Lake jars baked into the image, so nothing is downloaded at job start
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION}

ENV PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/project/app \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:${PATH}"

WORKDIR /opt/project
USER spark
CMD ["bash"]
