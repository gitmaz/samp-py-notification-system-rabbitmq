from __future__ import annotations

import asyncio

from .main import _worker_loop


def main() -> None:
    asyncio.run(_worker_loop())


if __name__ == "__main__":
    main()

