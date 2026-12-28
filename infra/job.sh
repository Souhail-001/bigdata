#!/bin/bash
set -eu
jars=$(echo /opt/jars/*.jar | tr ' ' ',')
exec spark-submit --master 'local[3]' --driver-memory 1800m --jars "$jars" \
  --conf spark.ui.showConsoleProgress=false app/pipeline.py "$1"
