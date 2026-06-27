# ─── logger.py ───────────────────────────────────────────────────────────────
# Custom logger dùng Rich — đẹp trên terminal, đồng thời ghi ra file

import logging
import sys
from rich.logging import RichHandler
from rich.console import Console
from config import LOG_FILE

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

console = Console()

def setup_logger(name: str = "monitor") -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)

    # ── Handler in ra terminal (Rich format)
    rich_handler = RichHandler(
        console=console,
        rich_tracebacks=True,
        show_path=False,
        markup=True,
    )
    rich_handler.setLevel(logging.INFO)

    # ── Handler ghi ra file (đầy đủ debug)
    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))

    if not logger.handlers:
        logger.addHandler(rich_handler)
        logger.addHandler(file_handler)

    return logger
