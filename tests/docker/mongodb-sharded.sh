#!/bin/bash
# A sharded MongoDB cluster in one container: a config server, shard sh1 with three members, shard
# sh2 with one, a spare sh3 that is running but not added, and two mongos on ports $1 and $1 + 1.
# Shards are reached through a mongos only, so just the mongos ports need publishing.
#
# The balancer is off, so chunks move only when a test moves them. A mongos holds a change back
# until every shard has reached its time, which a quiet shard does at its next no-op write; writing
# one every second keeps that wait short. Moved chunks are cleaned up at once, so they can move back.
set -euo pipefail
mongos_port=$1
rm -f /data/ready

start() { # <replica set> <role> <port>...
  local name=$1 role=$2 members="" port
  shift 2
  for port; do
    mkdir -p "/data/$name-$port"
    mongod "--$role" --replSet "$name" --port "$port" --dbpath "/data/$name-$port" \
      --wiredTigerCacheSizeGB 0.25 --oplogSize 1024 --setParameter periodicNoopIntervalSecs=1 \
      --setParameter orphanCleanupDelaySecs=0 \
      --setParameter reshardingMinimumOperationDurationMillis=0 \
      --logpath "/data/$name-$port.log" --fork >/dev/null
    members+="{_id: $port, host: '127.0.0.1:$port'},"
  done
  # A set of several members would wait out the election timeout for its first primary.
  mongosh --quiet --port "$1" --eval "rs.initiate({_id: '$name', members: [$members]});
    while (!db.hello().isWritablePrimary) {
      try { db.adminCommand({replSetStepUp: 1}); } catch (error) { sleep(100); }
    }" >/dev/null
}

start cfg configsvr 27019 &
start sh1 shardsvr 27021 27022 27023 &
start sh2 shardsvr 27031 &
start sh3 shardsvr 27041 &
wait
for port in "$mongos_port" "$((mongos_port + 1))"; do
  mongos --configdb cfg/127.0.0.1:27019 --port "$port" --bind_ip_all \
    --logpath "/data/mongos-$port.log" --fork >/dev/null
done
until mongosh --quiet --port "$mongos_port" --eval '
  sh.addShard("sh1/127.0.0.1:27021,127.0.0.1:27022,127.0.0.1:27023");
  sh.addShard("sh2/127.0.0.1:27031");
  sh.stopBalancer();' >/dev/null 2>&1; do
  sleep 1
done
touch /data/ready
echo "sharded cluster ready"
while pgrep -x mongos >/dev/null; do sleep 2; done
