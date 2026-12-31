"""Save a bbmb:// file returned by a handler API to a local path."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from app.broker import BBMBQueueAdapter, BrokerOperationError
from app.files import write_private
from app.worker.main import DEFAULT_BBMB_ADDRESS, _load_config, _resolve_str


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("uri", help="bbmb:// URI of the file")
    parser.add_argument("path", type=Path, help="where to save it")
    args = parser.parse_args()
    address = _resolve_str(
        _load_config(None, os.environ).get("bbmb_address"),
        default_value=DEFAULT_BBMB_ADDRESS,
        setting_name="bbmb_address",
    )
    try:
        data = BBMBQueueAdapter(address=address).get_file(args.uri)
        write_private(args.path, data)
    except (BrokerOperationError, OSError, ValueError) as error:
        print(f"could not fetch file: {error}", file=sys.stderr)
        return 1
    print(args.path.resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
