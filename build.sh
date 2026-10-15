#!/bin/bash
# =========================================================
# Unified Build Script for StreamSpan Kafka-Flink Pipeline
# Compiles all Java sources under src/main/java/streamspan/
# Produces: streamspan.jar
# =========================================================

set -e

CDIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$CDIR"

# 1. Dynamic JAVA_HOME discovery (macOS / Linux / WSL)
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

# 2. Dynamic Flink library discovery
if [ -n "$FLINK_HOME" ] && [ -d "$FLINK_HOME/lib" ]; then
    FLINK_LIB="$FLINK_HOME/lib/*"
elif [ -d "$HOME/.flink/lib" ]; then
    FLINK_LIB="$HOME/.flink/lib/*"
elif [ -d "/opt/flink/lib" ]; then
    FLINK_LIB="/opt/flink/lib/*"
elif [ -d "/opt/homebrew/opt/apache-flink/libexec/lib" ]; then
    FLINK_LIB="/opt/homebrew/opt/apache-flink/libexec/lib/*"
elif [ -d "/usr/local/opt/apache-flink/libexec/lib" ]; then
    FLINK_LIB="/usr/local/opt/apache-flink/libexec/lib/*"
else
    echo "WARNING: Could not find Flink lib directory in standard locations."
    echo "Falling back to ~/.flink/lib/*"
    FLINK_LIB="$HOME/.flink/lib/*"
fi

KAFKA_DEPS="$CDIR/dependencies/*"
CLASSPATH=".:${FLINK_LIB}:${KAFKA_DEPS}"

JAVAC_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
JAR_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}jar"

if ! command -v "$JAVAC_BIN" >/dev/null 2>&1 && ! command -v javac >/dev/null 2>&1; then
    echo "ERROR: javac compiler not found. Please install OpenJDK 17 or set JAVA_HOME."
    exit 1
fi

echo "============================================"
echo " Building streamspan.jar"
echo " Flink lib: ${FLINK_LIB}"
echo " JAVA_HOME: ${JAVA_HOME:-system default}"
echo "============================================"

echo "Cleaning previous build..."
rm -rf target streamspan.jar
mkdir -p target

echo "Compiling Java sources..."
SOURCES=$(find src/main/java -name "*.java")
"$JAVAC_BIN" --release 17 \
    -cp "$CLASSPATH" \
    -d target \
    $SOURCES

echo "Packaging streamspan.jar..."
"$JAR_BIN" cvf streamspan.jar -C target/ .

echo "============================================"
echo " Build SUCCESSFUL! Created streamspan.jar"
echo "============================================"

