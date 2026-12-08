"""homelake.toml editing: kind inference, add/remove keep the user's text."""

import pytest

from homelake.models import SourceSpec
from homelake.platform.sources import (
    add_source,
    infer_kind,
    load_sources,
    parse_option,
    remove_source,
)


def test_infer_kind_from_uri(tmp_path):
    assert infer_kind("data/*.csv") == ("csv", "data/*.csv")
    assert infer_kind("a/b.JSONL") == ("json", "a/b.JSONL")
    assert infer_kind("x.xlsx")[0] == "excel"
    assert infer_kind("https://api.x/y?format=csv")[0] == "api"
    assert infer_kind("postgresql://u@h/db")[0] == "postgres"
    with pytest.raises(ValueError, match="--kind"):
        infer_kind("data/readme")


def test_infer_kind_from_folder(tmp_path):
    (tmp_path / "2026" / "12").mkdir(parents=True)
    (tmp_path / "2026" / "12" / "a.csv").write_text("id\n1\n")
    (tmp_path / "notes.txt").write_text("ignored")
    assert infer_kind(str(tmp_path)) == ("csv", f"{tmp_path}/**/*.csv")
    (tmp_path / "b.json").write_text("[]")
    with pytest.raises(ValueError, match=r"\.csv, \.json"):
        infer_kind(str(tmp_path))
    (tmp_path / "empty").mkdir()
    with pytest.raises(ValueError, match="no supported files yet"):
        infer_kind(str(tmp_path / "empty"))
    empty = str(tmp_path / "empty")
    assert infer_kind(empty + "/", "csv") == ("csv", f"{empty}/**/*.csv")  # data lands later
    assert infer_kind(empty, "json") == ("json", f"{empty}/**/*.json")
    with pytest.raises(ValueError, match="does not read files"):
        infer_kind(empty, "api")
    assert infer_kind("data/odd.dat", "csv") == ("csv", "data/odd.dat")


def test_parse_option():
    assert parse_option("delim=;") == ("delim", ";")
    assert parse_option('partition_by=["room"]') == ("partition_by", ["room"])
    assert parse_option("header=true") == ("header", True)
    assert parse_option("records_path=hourly") == ("records_path", "hourly")
    with pytest.raises(ValueError):
        parse_option("novalue")


CONFIG = """# my sources
[sources.a]
kind = "csv"
uri = "a/*.csv"

# the API group
[sources.b]
kind = "api"
uri = "https://x"
"""


def test_add_then_remove_keeps_the_rest(tmp_path):
    cfg = tmp_path / "homelake.toml"
    cfg.write_text(CONFIG)
    spec = SourceSpec(
        "c", "csv", 'c/"q"/*.csv', {"partition_by": ["room"], "delim": ";"}, "federate", "ev"
    )
    add_source(cfg, spec)
    (c,) = [s for s in load_sources(cfg) if s.name == "c"]
    assert c == spec
    assert cfg.read_text().startswith(CONFIG)

    remove_source(cfg, "c")
    assert cfg.read_text() == CONFIG
    remove_source(cfg, "a")
    assert (
        cfg.read_text()
        == '# my sources\n# the API group\n[sources.b]\nkind = "api"\nuri = "https://x"\n'
    )
    remove_source(cfg, "b")
    assert [s.name for s in load_sources(cfg)] == []


def test_add_refuses_bad_or_duplicate_names(tmp_path):
    cfg = tmp_path / "homelake.toml"
    add_source(cfg, SourceSpec("a", "csv", "a.csv"))  # creates the file
    with pytest.raises(ValueError, match="already exists"):
        add_source(cfg, SourceSpec("a", "csv", "b.csv"))
    with pytest.raises(ValueError, match="table name"):
        add_source(cfg, SourceSpec("my-source", "csv", "b.csv"))
    with pytest.raises(KeyError):
        remove_source(cfg, "nope")
