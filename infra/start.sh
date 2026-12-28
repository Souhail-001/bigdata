#!/bin/bash
set -eu
case "$1" in
  namenode)
    if [ ! -f /storage/name/current/VERSION ]; then
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode ;;
  datanode) exec hdfs datanode ;;
  metastore)
    schematool -dbType postgres -info || schematool -dbType postgres -initSchema
    exec hive --service metastore ;;
  *) exit 2 ;;
esac
