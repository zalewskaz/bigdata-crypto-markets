#!/bin/sh
set -e

mkdir -p /data/hbase /data/zookeeper /data/tmp
/opt/hbase/bin/start-hbase.sh
/opt/hbase/bin/hbase-daemon.sh start rest -p 8080

trap '/opt/hbase/bin/hbase-daemon.sh stop rest; /opt/hbase/bin/stop-hbase.sh; exit 0' TERM INT

while true; do
  sleep 60 &
  wait $!
done