#!/bin/sh
set -e

mkdir -p /data/hbase /data/zookeeper /data/tmp
/opt/hbase/bin/start-hbase.sh
/opt/hbase/bin/hbase-daemon.sh start rest -p 8080

if [ -f /scripts/create_tables.sh ]; then
  i=0
  until curl -sf http://localhost:8080/version/cluster > /dev/null || [ "$i" -ge 30 ]; do
    i=$((i + 1))
    sleep 2
  done
  sh /scripts/create_tables.sh
fi

trap '/opt/hbase/bin/hbase-daemon.sh stop rest; /opt/hbase/bin/stop-hbase.sh; exit 0' TERM INT

while true; do
  sleep 60 &
  wait $!
done