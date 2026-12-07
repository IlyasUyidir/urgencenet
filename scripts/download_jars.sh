#!/bin/sh
# Downloads the jars Spark needs (S3/MinIO, Delta, Kafka, GraphFrames) into work/jars
cd "$(dirname "$0")/.." && mkdir -p work/jars && cd work/jars
M=https://repo1.maven.org/maven2
for u in org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
         com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
         io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
         io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
         org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
         org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
         org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
         org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; do
  curl -fLO -C - "$M/$u"
done
curl -fLO -C - https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar
