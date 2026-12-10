#!/bin/sh
# One cluster member. NODE_HOST is the name the other members reach it by: the
# compose service name. /data outlives a restart of the container, so a killed
# node comes back with its files and its log.
set -e
: "${NODE_HOST:?set NODE_HOST to this node's service name}"
: "${CLUSTER_SECRET:=antithesis cluster secret}"
mkdir -p /data
exec /opt/barch/barchd --port 14000 --dir /data \
    -c raft_port=15100 \
    -c external_host="$NODE_HOST" \
    -c cluster_heartbeat_ms=500 \
    -c cluster_secret="$CLUSTER_SECRET" \
    "$@"
