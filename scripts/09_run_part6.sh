#!/usr/bin/env bash
# Partie 6: GraphFrames (PySpark), GraphX (Scala), then comparison, exports and figure.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
J="docker compose exec -T jupyter"
BASE=s3a://lake/gold/graph_analysis
S3A='--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000
  --conf spark.hadoop.fs.s3a.path.style.access=true
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false'

case "${1:-all}" in graphframes|all)
  $J /opt/spark/bin/spark-submit \
    --packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 \
    --repositories https://repos.spark-packages.org,https://repo.maven.apache.org/maven2 \
    /workspace/scripts/09_part6_graphframes.py ;;
esac
case "${1:-all}" in graphx|all)
  # The Spark image bundles scala-compiler 2.12.18: no sbt needed.
  $J sh -c 'mkdir -p /tmp/graphx && java -cp "/opt/spark/jars/*" scala.tools.nsc.Main -usejavacp \
    -d /tmp/graphx/graphx-analysis.jar /workspace/scala/GraphXAnalysis.scala'
  $J sh -c "AWS_ACCESS_KEY_ID=\$MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY=\$MINIO_ROOT_PASSWORD \
    /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=jupyter \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.hadoop.fs.s3a.access.key=\$MINIO_ROOT_USER --conf spark.hadoop.fs.s3a.secret.key=\$MINIO_ROOT_PASSWORD \
    $(echo $S3A) --class GraphXAnalysis /tmp/graphx/graphx-analysis.jar $BASE" ;;
esac
case "${1:-all}" in compare|all)
  $J python3 /workspace/scripts/10_part6_compare.py ;;
esac
