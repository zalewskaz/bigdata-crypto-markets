#!/bin/sh
set -e

EXISTING=$(printf 'list\nexit\n' | /opt/hbase/bin/hbase shell -n 2>/dev/null || true)
CMDS=""

add_table() {
  name="$1"
  spec="$2"
  if printf '%s\n' "$EXISTING" | grep -qx "$name"; then
    echo "Table '$name' already exists, skipping."
  else
    echo "Queuing creation of table '$name'..."
    CMDS="${CMDS}create '${name}', ${spec}\n"
  fi
}

add_table "daily_view"   "'crypto', 'market', 'macro', 'trades'"
add_table "correlations" "'stats'"
add_table "hourly_stats" "'stats'"

if [ -n "$CMDS" ]; then
  printf '%b' "${CMDS}list\nexit\n" | /opt/hbase/bin/hbase shell -n
else
  echo "All HBase tables already exist."
fi