FROM flink:1.18.1-java17

# Set up directories
WORKDIR /app
COPY . /app

# Install Python for benchmark scripts
RUN apt-get update && apt-get install -y python3 python3-pip python3-yaml python3-matplotlib && \
    pip3 install pandas numpy --break-system-packages

# Build the project
RUN ./build.sh

# Environment variables for Flink
ENV FLINK_CONF_DIR=/app/flink_conf

# Entry point will be overridden by docker run
CMD ["/bin/bash"]
