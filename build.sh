#!/bin/bash
# Script to compile modularized SpanningWatermark project and create span.jar

echo "Cleaning up classes/ directory and old span.jar..."
rm -rf classes span.jar
mkdir -p classes

echo "Compiling Java files..."
javac --release 17 -cp "/opt/flink/lib/*:/opt/flink/opt/*:/opt/kafka/libs/*:dependencies/*" -d classes \
  StreamingJob.java \
  core/event/*.java \
  core/metrics/*.java \
  core/watermark/*.java \
  core/watermark/strategy/*.java \
  core/pipeline/source/*.java \
  core/pipeline/sink/*.java \
  core/pipeline/operator/*.java \
  core/algorithm/*.java \
  core/simulator/*.java

if [ $? -eq 0 ]; then
  echo "Creating span.jar..."
  jar cvf span.jar -C classes/ .
  echo "Build successful!"
else
  echo "Compilation failed."
  exit 1
fi
