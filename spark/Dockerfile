# The image every Spark job runs in: the official Spark image, Iceberg's two jars and pytest.
# The Spark tag, the Iceberg version and the two checksums change together (CLAUDE.md).
FROM apache/spark:4.1.4-scala2.13-java21-python3-ubuntu

USER root

# Iceberg's Spark runtime and its AWS bundle (the S3 client that reads with vended credentials),
# in Spark's own jar folder, so no job downloads anything. Each jar must match the SHA-256 that
# Maven Central publishes next to it, or the build stops.
RUN curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
        https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    && curl -fsSL -o /opt/spark/jars/iceberg-aws-bundle-1.12.0.jar \
        https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    && cd /opt/spark/jars \
    && echo "3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82  iceberg-spark-runtime-4.1_2.13-1.12.0.jar" | sha256sum -c - \
    && echo "dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957  iceberg-aws-bundle-1.12.0.jar" | sha256sum -c -

# pytest for the in-image tests (make test-spark), at the version the host's uv.lock has.
RUN pip install --no-cache-dir pytest==9.2.0

# PySpark from Spark's own folder, so plain `python3` (pytest) can import it, as the jobs that
# spark-submit starts can.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip

# Nothing runs as root at run time.
USER spark
