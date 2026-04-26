import argparse
import sys


def _seed_file(path: str) -> int:
    from fedicrawler.seeds import hosts_from_file, hosts_from_lines, queue_seed_hosts

    hosts = hosts_from_lines(sys.stdin) if path == "-" else hosts_from_file(path)
    queued = queue_seed_hosts(hosts)
    print(f"queued {len(queued)} seed hosts")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m fedicrawler")
    subparsers = parser.add_subparsers(dest="command")

    seed_file = subparsers.add_parser("seed-file", help="Queue seed hosts from a file or stdin")
    seed_file.add_argument("path", help="Path to a newline-delimited seed file, or '-' for stdin")

    args = parser.parse_args(argv)
    if args.command == "seed-file":
        return _seed_file(args.path)

    import uvicorn

    uvicorn.run("fedicrawler.api.main:app", host="0.0.0.0", port=8000)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
