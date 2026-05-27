import socket
from pathlib import Path


HOST = "127.0.0.1"
PORT = 6343
INPUT_FILE = Path("in.json")


def main() -> None:
    data = INPUT_FILE.read_bytes()

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sent = sock.sendto(data, (HOST, PORT))

    print(f"sent {sent} bytes to {HOST}:{PORT}")


if __name__ == "__main__":
    main()
