"""Load source declarations from a TOML file (homelake.toml)."""

from __future__ import annotations

import tomllib
from pathlib import Path

from homelake.models import SourceSpec


def load_sources(path: str | Path = "homelake.toml") -> list[SourceSpec]:
    data = tomllib.loads(Path(path).read_text())
    return [
        SourceSpec(
            name=name,
            kind=s["kind"],
            uri=s["uri"],
            options=s.get("options", {}),
            mode=s.get("mode", "ingest"),
            dataset=s.get("dataset", ""),
        )
        for name, s in data.get("sources", {}).items()
    ]
