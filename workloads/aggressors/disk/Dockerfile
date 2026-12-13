FROM ubuntu:24.04

RUN apt-get update && \
    apt-get install -y --no-install-recommends stress-ng && \
    rm -rf /var/lib/apt/lists/*

# Stresses synchronous block I/O (wbytes/wios + io.pressure)
CMD ["stress-ng", "--hdd", "1", "--hdd-bytes", "128M", "--hdd-opts", "sync", "--metrics-brief"]
