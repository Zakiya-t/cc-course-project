import os
import socket
import time

TARGET_HOST = os.getenv("TARGET_HOST", "iarm-victim.iarm-workloads.svc.cluster.local")
TARGET_PORT = int(os.getenv("TARGET_PORT", "8000"))
PAYLOAD_BYTES = int(os.getenv("PAYLOAD_BYTES", "65536"))
SLEEP_SEC = float(os.getenv("SLEEP_SEC", "0.005"))


def main():
    payload = (
        f"GET /work/network?size_kb=256 HTTP/1.1\r\n"
        f"Host: {TARGET_HOST}:{TARGET_PORT}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")

    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_chunk = b"X" * min(PAYLOAD_BYTES, 32768)

    while True:
        # 1. Sustained HTTP transfer against cluster service to load virtual NIC queues
        try:
            with socket.create_connection((TARGET_HOST, TARGET_PORT), timeout=2) as s:
                s.sendall(payload)
                while s.recv(65536):
                    pass
        except OSError:
            pass

        # 2. Additional UDP burst on pod network interface
        try:
            udp_sock.sendto(udp_chunk, (TARGET_HOST, 9999))
        except OSError:
            pass

        if SLEEP_SEC > 0:
            time.sleep(SLEEP_SEC)


if __name__ == "__main__":
    main()
