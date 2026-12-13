from __future__ import annotations

import logging
import signal
import threading

from .api import create_server
from .settings import Settings
from .storage import Catalog


def build_catalog(settings: Settings):
    if settings.backend == "postgres":
        from .postgres_storage import PostgresCatalog
        return PostgresCatalog(settings.database_url)
    return Catalog(settings.database_url)


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    catalog = build_catalog(settings)
    server = create_server(catalog, settings.host, settings.port)
    def stop(*_args):
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        logging.getLogger(__name__).info("IP Fabric API listening on %s:%s", settings.host, settings.port)
        server.serve_forever()
    finally:
        server.server_close()
        catalog.close()
