#!/bin/bash
# =========================================================
# Kafka KRaft Broker Manager
# Ensures Kafka KRaft broker is running on port 9092
# and recreates clean topic signals-topic (16 partitions)
# =========================================================

set -e

CDIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )/../.." >/dev/null 2>&1 && pwd )"
if [ -d "$CDIR/kafka_server" ]; then
    KAFKA_DIR="$CDIR/kafka_server"
elif [ -d "$CDIR/scripts/kafka_server" ]; then
    KAFKA_DIR="$CDIR/scripts/kafka_server"
else
    KAFKA_DIR="$CDIR/kafka-baseline/kafka_server"
fi
KAFKA_BIN="$KAFKA_DIR/bin"
KAFKA_CFG="$KAFKA_DIR/config/kraft"

if [ -z "$JAVA_HOME" ]; then
    if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then
        export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
    elif command -v brew >/dev/null 2>&1 && [ -d "$(brew --prefix openjdk@17 2>/dev/null)/libexec/openjdk.jdk/Contents/Home" ]; then
        export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
    elif [ -d "/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home" ]; then
        export JAVA_HOME="/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home"
    elif [ -d "/usr/lib/jvm/java-17-openjdk" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk"
    elif [ -d "/usr/lib/jvm/java-17-openjdk-amd64" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
    elif [ -d "/usr/lib/jvm/java-17-openjdk-arm64" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-arm64"
    elif command -v java >/dev/null 2>&1; then
        JAVA_EXEC="$(which java)"
        JAVA_REAL="$(readlink -f "$JAVA_EXEC" 2>/dev/null || realpath "$JAVA_EXEC" 2>/dev/null || echo "$JAVA_EXEC")"
        export JAVA_HOME="$(dirname "$(dirname "$JAVA_REAL")")"
    fi
fi
if [ -n "$JAVA_HOME" ] && [ -d "$JAVA_HOME/bin" ]; then
    export PATH="$JAVA_HOME/bin:$PATH"
fi

export LOG_DIR="/tmp/streamspan_kafka_logs"
mkdir -p "$LOG_DIR"

if nc -z localhost 9092 2>/dev/null; then
    echo "[Kafka] Broker is already running on localhost:9092."
else
    echo "[Kafka] Starting KRaft broker..."
    pkill -f "kafka.Kafka" 2>/dev/null || true
    sleep 1

    rm -rf "$CDIR/kafka_logs/kraft-combined-logs"
    mkdir -p "$CDIR/kafka_logs/kraft-combined-logs"

    CLUSTER_ID=$("$KAFKA_BIN/kafka-storage.sh" random-uuid)
    SERVER_PROPS="$CDIR/kafka_logs/server.properties"
    cp "$KAFKA_CFG/server.properties" "$SERVER_PROPS"

    if command -v gsed >/dev/null 2>&1; then
        gsed -i "s|log.dirs=.*|log.dirs=$CDIR/kafka_logs/kraft-combined-logs|" "$SERVER_PROPS"
        gsed -i "s|#listeners=.*|listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093|" "$SERVER_PROPS"
        gsed -i "s|^listeners=.*|listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093|" "$SERVER_PROPS"
        gsed -i "s|^auto.create.topics.enable=.*|auto.create.topics.enable=false|" "$SERVER_PROPS"
    else
        sed -i '' "s|log.dirs=.*|log.dirs=$CDIR/kafka_logs/kraft-combined-logs|" "$SERVER_PROPS"
        sed -i '' "s|#listeners=.*|listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093|" "$SERVER_PROPS"
        sed -i '' "s|^listeners=.*|listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093|" "$SERVER_PROPS"
        sed -i '' "s|^auto.create.topics.enable=.*|auto.create.topics.enable=false|" "$SERVER_PROPS"
    fi
    grep -q '^auto.create.topics.enable=' "$SERVER_PROPS" || echo 'auto.create.topics.enable=false' >> "$SERVER_PROPS"

    "$KAFKA_BIN/kafka-storage.sh" format --config "$SERVER_PROPS" --cluster-id "$CLUSTER_ID" --ignore-formatted >/dev/null 2>&1
    "$KAFKA_BIN/kafka-server-start.sh" "$SERVER_PROPS" > "$CDIR/kafka_logs/kafka-server.log" 2>&1 &

    for i in {1..30}; do
        if nc -z localhost 9092 2>/dev/null; then
            echo "[Kafka] Broker is ready!"
            break
        fi
        sleep 1
    done
fi

TOPIC_NAME="${1:-signals-topic}"
PARTITION_COUNT="${2:-16}"

# Purge & recreate topic for a clean benchmark run
echo "[Kafka] Purging & creating fresh topic '$TOPIC_NAME' with $PARTITION_COUNT partitions..."
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --delete --topic "$TOPIC_NAME" 2>/dev/null || true
sleep 1
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 \
    --create \
    --topic "$TOPIC_NAME" \
    --partitions "$PARTITION_COUNT" \
    --replication-factor 1
sleep 2
