FROM ubuntu:24.04

RUN apt-get update && \
    apt-get install -y --no-install-recommends stress-ng && \
    rm -rf /var/lib/apt/lists/*

CMD ["stress-ng", "--cpu", "1", "--cpu-load", "80", "--metrics-brief"]

