"""Run the service: `uv run market-data`."""
from __future__ import annotations

import logging
import socket
import sys

import uvicorn

from .app import create_app
from .config import ConfigError, load_settings


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        settings = load_settings()
    except ConfigError as e:
        sys.exit(f"market-data: {e}")
    hosts = settings.hosts
    if len(hosts) == 1:
        uvicorn.run(create_app(settings), host=hosts[0], port=settings.port, log_config=None)
        return
    # Several addresses (127.0.0.1 for clients on this box, the LAN address for the rest): one socket each.
    socks = []
    for h in hosts:
        fam = socket.AF_INET6 if ":" in h else socket.AF_INET
        sock = socket.socket(fam, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((h, settings.port))
        socks.append(sock)
    server = uvicorn.Server(uvicorn.Config(create_app(settings), log_config=None))
    server.run(sockets=socks)


if __name__ == "__main__":
    main()
