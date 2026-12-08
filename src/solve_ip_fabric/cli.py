from __future__ import annotations

import argparse
import json

from .api import serve
from .ingest import ingest_jsonl
from .search import hybrid_search
from .storage import Catalog


def main() -> None:
    parser = argparse.ArgumentParser(description="Solve IP Knowledge Fabric")
    parser.add_argument("--db", default="data/catalog.sqlite")
    sub = parser.add_subparsers(dest="command", required=True)
    ingest = sub.add_parser("ingest")
    ingest.add_argument("path")
    ingest.add_argument("--stream")
    search = sub.add_parser("search")
    search.add_argument("query")
    search.add_argument("--limit", type=int, default=10)
    search.add_argument("--source")
    sub.add_parser("stats")
    api = sub.add_parser("serve")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    catalog = Catalog(args.db)
    try:
        if args.command == "ingest":
            result = ingest_jsonl(catalog, args.path, args.stream)
        elif args.command == "search":
            result = hybrid_search(catalog, args.query, args.limit, args.source)
        elif args.command == "stats":
            result = catalog.stats()
        else:
            serve(catalog, args.host, args.port)
            return
        print(json.dumps(result, indent=2, default=str))
    finally:
        catalog.close()
