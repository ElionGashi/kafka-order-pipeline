#!/usr/bin/env bash
# Start a single-node Kafka (KRaft) broker on Linux / WSL / macOS.
# Needs JDK 17+ on PATH and Apache Kafka 4.x extracted at $KAFKA_HOME.
#   curl -LO https://dlcdn.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz
#   tar -xzf kafka_2.13-4.4.0.tgz && export KAFKA_HOME=$PWD/kafka_2.13-4.4.0
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
: "${KAFKA_HOME:?set KAFKA_HOME to your extracted Kafka folder}"
state="$root/.kafka"; data="$state/data"; conf="$state/server.properties"
mkdir -p "$state"
sed "s#__LOG_DIR__#$data#" "$root/infra/kafka/server.properties" > "$conf"
if [ ! -f "$data/meta.properties" ]; then
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone \
    -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$conf"
fi
exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$conf"
