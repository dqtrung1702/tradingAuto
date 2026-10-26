"""CLI: serve webapp (tự động ingest/backfill), hoặc xem phân tích snapshot offline."""

from __future__ import annotations

import argparse
import asyncio
import ipaddress
import logging
import logging
from typing import Optional

import uvicorn

from .analyzer import snapshot_from_store
from .config import Settings, get_settings

logging.basicConfig(level=logging.WARNING, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def validate_local_host(host: str) -> None:
    if host.lower() == "localhost":
        return

    try:
        address = ipaddress.ip_address(host)
    except ValueError as exc:
        raise ValueError("Web server host must be localhost or a loopback IP address.") from exc

    if not address.is_loopback:
        raise ValueError("Web server host must be localhost or a loopback IP address.")


def cmd_analyze(args, settings: Settings) -> None:
    snap = snapshot_from_store(settings, symbol=args.symbol)
    if snap is None:
        raise SystemExit("Không có dữ liệu để phân tích.")
    print(f"Symbol: {snap.symbol}")
    print(f"Bias: {snap.bias} | Trend H4={snap.trend_h4} H1={snap.trend_h1}")
    print(f"Giá cuối: {snap.last_price}")
    print("\nZones (dưới -> trên):")
    for z in sorted(snap.zones, key=lambda x: x.lower):
        print(f"- {z.lower:.2f}–{z.upper:.2f} {z.label} [{z.kind}] bias={z.bias} reason={z.reason}")
    print("\nChú thích:")
    for line in snap.annotations:
        print(f"- {line}")


def cmd_serve(args, settings: Settings) -> None:
    host = args.host or settings.web_host
    port = args.port or settings.web_port
    validate_local_host(host)
    uvicorn.run(
        "app.main:app",
        host=host,
        port=port,
        reload=args.reload,
        log_level="warning",
        access_log=False,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Liquidity zone webapp")
    sub = parser.add_subparsers(dest="command", required=True)

    analyze_parser = sub.add_parser("analyze", help="Phân tích zones/annotations từ dữ liệu parquet hiện có")
    analyze_parser.add_argument("--symbol", default=None)

    serve_parser = sub.add_parser("serve", help="Chạy webapp hiển thị biểu đồ + zones")
    serve_parser.add_argument("--host", default=None)
    serve_parser.add_argument("--port", type=int, default=None)
    serve_parser.add_argument("--reload", action="store_true", default=False)

    args = parser.parse_args()
    settings = get_settings()

    if args.command == "analyze":
        cmd_analyze(args, settings)
    elif args.command == "serve":
        cmd_serve(args, settings)
    else:  # pragma: no cover
        parser.print_help()


if __name__ == "__main__":  # pragma: no cover
    main()
