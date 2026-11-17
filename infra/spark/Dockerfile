# Spark 4.1.3 with the Kafka connector, for streaming/process_feeds.py.
#
# Base: the official Apache Spark image (Spark 4.1.3, Scala 2.13, Java 21,
# Python 3.10, Ubuntu). Spark runs here instead of on Windows because Spark on
# Windows needs Hadoop's winutils.exe/hadoop.dll, which are only available from
# third-party sources (see docs/decisions.md).
FROM apache/spark:4.1.3-scala2.13-java21-python3-ubuntu

USER root

# The Kafka connector and the libraries it needs that the image doesn't have.
# Versions from the connector's Maven POM (spark-sql-kafka-0-10_2.13 4.1.3:
# kafka-clients 3.9.1, commons-pool2 2.12.1). Each download is checked against
# its SHA-1 from Maven Central, so a changed or broken file stops the build.
# Putting them in /opt/spark/jars means nothing is downloaded when a job starts.
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -e; cd /opt/spark/jars; \
    while read -r sha1 path; do \
      file="$(basename "$path")"; \
      wget -q "$MAVEN/$path" -O "$file"; \
      echo "$sha1  $file" | sha1sum -c -; \
    done <<'EOF'
fa6f5869ac9f8f183e1941e0a8faae6257fd1ca2 org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.3/spark-sql-kafka-0-10_2.13-4.1.3.jar
3903171bdc843d9560916a91ada4ecf9d10db1e7 org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.3/spark-token-provider-kafka-0-10_2.13-4.1.3.jar
86ca079953ed5606257ff298c24666b26da6985b org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar
e5c7b6c9f5a4b59be2bba213fbec70b413376fc1 org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar
EOF

# pytest, to run the Spark tests inside this container (same pin as requirements.txt).
RUN python3 -m pip install --no-cache-dir pytest==9.1.1

USER spark
WORKDIR /opt/project
