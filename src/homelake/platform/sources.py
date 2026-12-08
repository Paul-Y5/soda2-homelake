"""Source declarations in homelake.toml: load them, and add/remove one from the CLI.

The file stays the source of truth (readable, versionable). Edits are textual so
the user's comments and layout survive: `add` appends a block, `remove` cuts one.
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path

from homelake.models import SourceSpec

NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
EXTENSIONS = {
    ".csv": "csv",
    ".tsv": "csv",
    ".json": "json",
    ".jsonl": "json",
    ".ndjson": "json",
    ".parquet": "parquet",
    ".avro": "avro",
    ".orc": "orc",
    ".xml": "xml",
    ".pdf": "pdf",
    ".xlsx": "excel",
}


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


def infer_kind(uri: str, kind: str | None = None) -> tuple[str, str]:
    """(kind, uri) from what the URI looks like. A folder becomes a recursive glob
    over the one file type it holds, or over `kind`'s files if given (an empty
    folder where data will land): `data/raw/sensors` -> `data/raw/sensors/**/*.csv`."""
    folder = Path(uri)
    if folder.is_dir():
        base = uri.rstrip("/")
        if kind:
            ext = next((e for e, k in EXTENSIONS.items() if k == kind), None)  # main one
            if ext is None:
                raise ValueError(f"{kind} does not read files; {uri} is a folder")
            return kind, f"{base}/**/*{ext}"
        found = {
            p.suffix.lower()
            for p in folder.rglob("*")
            if p.is_file() and p.suffix.lower() in EXTENSIONS
        }
        kinds = {EXTENSIONS[e] for e in found}
        if len(kinds) != 1:
            what = ", ".join(sorted(found)) or "no supported files yet"
            raise ValueError(
                f"cannot tell the kind of {uri} ({what}): pass --kind, or a glob such as "
                f"{base}/**/*.csv"
            )
        pattern = f"*{found.pop()}" if len(found) == 1 else "*"
        return kinds.pop(), f"{base}/**/{pattern}"
    if kind:
        return kind, uri
    if uri.startswith(("postgresql://", "postgres://")):
        return "postgres", uri
    if uri.startswith(("http://", "https://")):
        return "api", uri
    kind = EXTENSIONS.get(Path(uri.split("?")[0]).suffix.lower())
    if kind is None:
        raise ValueError(f"cannot tell the kind of {uri}: pass --kind")
    return kind, uri


def parse_option(pair: str) -> tuple[str, object]:
    """`delim=;` -> ('delim', ';'); TOML values are understood: `partition_by=["room"]`."""
    key, sep, value = pair.partition("=")
    if not sep or not key:
        raise ValueError(f"--option expects KEY=VALUE, got '{pair}'")
    try:
        return key, tomllib.loads(f"v = {value}")["v"]
    except tomllib.TOMLDecodeError:
        return key, value


def add_source(path: str | Path, spec: SourceSpec) -> None:
    if not NAME.fullmatch(spec.name):
        raise ValueError(
            f"source name '{spec.name}' must be letters, digits and _ (it becomes a table name)"
        )
    path = Path(path)
    text = path.read_text() if path.exists() else ""
    if text and spec.name in {s.name for s in load_sources(path)}:
        raise ValueError(f"source '{spec.name}' already exists in {path}")
    lines = [
        f"[sources.{spec.name}]",
        f"kind = {_toml(spec.kind)}",
        f"uri = {_toml(spec.uri)}",
        f"mode = {_toml(spec.mode)}",
    ]
    if spec.dataset != spec.name:
        lines.append(f"dataset = {_toml(spec.dataset)}")
    if spec.options:
        lines.append(f"options = {_toml(spec.options)}")
    if text:
        text = text.rstrip("\n") + "\n\n"  # one blank line between blocks
    path.write_text(text + "\n".join(lines) + "\n")


def remove_source(path: str | Path, name: str) -> None:
    """Cut the [sources.<name>] block (up to the next table header). Comments above
    it are left alone: they may introduce a whole group of sources."""
    path = Path(path)
    lines = path.read_text().splitlines(keepends=True)
    header = re.compile(rf'^\s*\[\s*sources\.(?:{re.escape(name)}|"{re.escape(name)}")\s*\]')
    start = next((i for i, line in enumerate(lines) if header.match(line)), None)
    if start is None:
        raise KeyError(f"no source named '{name}' in {path}")
    end = next(
        (i for i in range(start + 1, len(lines)) if lines[i].lstrip().startswith("[")),
        len(lines),
    )
    while end > start + 1 and lines[end - 1].lstrip().startswith("#"):
        end -= 1  # a comment right before the next header belongs to the next source
    rest = lines[:start] + lines[end:]
    path.write_text("".join(rest).rstrip("\n") + "\n" if any(x.strip() for x in rest) else "")


def _toml(v: object) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int | float):
        return repr(v)
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)  # JSON strings are valid TOML basic strings
    if isinstance(v, list):
        return "[" + ", ".join(_toml(x) for x in v) + "]"
    if isinstance(v, dict):
        items = ", ".join(
            f"{k if NAME.fullmatch(k) else _toml(k)} = {_toml(x)}" for k, x in v.items()
        )
        return "{ " + items + " }"
    raise ValueError(f"cannot write {v!r} to TOML")
