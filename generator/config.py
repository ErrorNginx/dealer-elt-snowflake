"""Load the shared source configuration (config/sources.yaml)."""

from __future__ import annotations

import os
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = Path(os.environ.get("DEALER_ELT_CONFIG", PROJECT_ROOT / "config" / "sources.yaml"))
DATA_ROOT = Path(os.environ.get("DEALER_ELT_DATA", PROJECT_ROOT / "data"))


@lru_cache(maxsize=1)
def load_config(path: str | None = None) -> dict[str, Any]:
    with open(path or CONFIG_PATH, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    if os.environ.get("SCALE"):
        cfg["business"]["scale"] = float(os.environ["SCALE"])
    return cfg


def file_source(name: str, cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or load_config()
    for src in cfg["file_sources"]:
        if src["name"] == name:
            return src
    raise KeyError(f"Unknown file source: {name}")


def dealer_sources(cfg: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    cfg = cfg or load_config()
    return [s for s in cfg["file_sources"] if s["entity"] == "parts_sales"]


def start_date(cfg: dict[str, Any] | None = None) -> date:
    cfg = cfg or load_config()
    return date.fromisoformat(str(cfg["business"]["start_date"]))


def landing_dir(src: dict[str, Any], day: date) -> Path:
    """Local folder for one feed and business day: data/landing/<path>/dt=YYYY-MM-DD/."""
    return DATA_ROOT / "landing" / src["path"] / f"dt={day.isoformat()}"


def file_name(src: dict[str, Any], day: date) -> str:
    return src["file_name"].format(yyyymmdd=day.strftime("%Y%m%d"))
