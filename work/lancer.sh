#!/bin/bash
# ./lancer.sh ex04_transformation.py [arguments]
cd /home/jovyan/work
exec spark-submit --master spark://spark-master:7077 \
  --conf spark.cores.max=1 --driver-memory 512m --executor-memory 512m \
  --conf spark.ui.showConsoleProgress=false \
  --driver-java-options "-Dlog4j.configurationFile=file:/home/jovyan/work/log4j2.properties" \
  "$@"
