from __future__ import annotations

import argparse
import ipaddress
import logging

import uvicorn

from .analyzer import snapshot_from_store
from .config import Settings, get_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def validate_local_host(host: str) -> None:
    if not isinstance(host, str):
        raise ValueError("Web server host must be localhost or a loopback IP address.")
    clean = host.strip()
    if not clean:
        raise ValueError("Web server host must be localhost or a loopback IP address.")
    if clean.lower() == "localhost":
        return

    try:
        address = ipaddress.ip_address(clean)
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
    host = (args.host if args.host is not None else settings.web_host)
    port = args.port if args.port is not None else settings.web_port
    validate_local_host(host)
    if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
        raise ValueError("Web server port must be an integer between 1 and 65535.")
    uvicorn.run(
        "app.main:app",
        host=host.strip(),
        port=port,
        reload=args.reload,
        log_level="info",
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
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
