# Custom Apache Spark 3.5.5 + Hadoop S3A (MinIO) + JupyterLab + MinIO mc image
# Shared by spark-master, spark-worker-1, spark-worker-2, spark-history, and jupyter
# to guarantee identical Python, Java, Scala, Spark, and S3A JAR versions everywhere.

FROM cgr.dev/chainguard/minio-client:latest AS minio-client

FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root

# Pin Hadoop AWS / AWS SDK JARs matching Spark 3.5.5's bundled Hadoop 3.3.4
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262

RUN set -eux; \
    curl -fSL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      -o "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fSL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      -o "/opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"

# Copy MinIO client binary (`mc`) so verification/upload scripts work inside containers
COPY --from=minio-client /usr/bin/mc /usr/local/bin/mc

# Install Python packages for JupyterLab, MinIO S3 verification, Kafka, and pytest
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

# Prepare shared Spark event log directory (writable by both jupyter UID 1000 and spark UID 185)
RUN mkdir -p /opt/spark/spark-events /workspace \
    && chmod 1777 /opt/spark/spark-events

# Create non-root developer user (UID 1000) for JupyterLab to keep host volume ownership clean
RUN groupadd -g 1000 jovyan \
    && useradd -m -u 1000 -g 1000 -s /bin/bash jovyan \
    && chown -R jovyan:jovyan /home/jovyan

ENV SPARK_HOME=/opt/spark
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PATH=/opt/spark/bin:/opt/spark/sbin:${PATH}

WORKDIR /workspace
USER spark
