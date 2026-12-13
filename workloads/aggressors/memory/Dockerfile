FROM ubuntu:24.04

RUN apt-get update && \
    apt-get install -y --no-install-recommends stress-ng && \
    rm -rf /var/lib/apt/lists/*

# Stresses page allocation and continuous memory touching (reclaim / page-fault pressure)
CMD ["stress-ng", "--vm", "1", "--vm-bytes", "220M", "--vm-keep", "--metrics-brief"]
