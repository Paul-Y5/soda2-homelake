"""HomeLake Studio: a Streamlit UI that shows the mechanisms working.

Run: homelake studio   (needs: uv sync --extra studio). Listens on localhost only:
the SQL editor can read and write files on this machine.

Tabs (each one shows a requirement, so the presentation follows them):
  SQL         one editor over the lake, federated sources and the catalog (hl.*)
  Compaction  a background query loop keeps running while compaction commits:
              file count drops, 0 errors, same row count
  Lineage     a row back to its silver file, ingest, bronze copy and source (or, for
              gold, to the SQL and the input snapshots it was computed from)

Streamlit reruns this script on every click, so long-lived things (catalog, query
loop, compaction job) live in st.cache_resource, and their threads never call st.*.
"""

from __future__ import annotations

import os
import time

import pandas as pd
import streamlit as st

from homelake.compaction.compactor import Compactor
from homelake.compaction.scorer import POLICIES, score
from homelake.platform import cli
from homelake.platform.live import CompactJob, QueryLoop
from homelake.platform.sources import load_sources
from homelake.query import QueryService, lineage

CONFIG = os.getenv("HOMELAKE_CONFIG", "homelake.toml")
MAX_SHOWN = 10_000  # rows sent to the browser


@st.cache_resource
def lake():
    """Catalog + store, opened and checked once (same as the CLI)."""
    return cli._open()


def federated():
    try:
        return [s for s in load_sources(CONFIG) if s.mode == "federate"]
    except FileNotFoundError:
        return []  # no homelake.toml: ingested datasets + hl.* only


def query_service() -> QueryService:
    return QueryService(*lake(), federated())


@st.cache_resource
def query_loop() -> QueryLoop:
    return QueryLoop(query_service)


@st.cache_resource
def compact_job() -> CompactJob:
    return CompactJob()


# ---- page ---------------------------------------------------------------------

st.set_page_config(page_title="HomeLake Studio", layout="wide")
st.title("HomeLake Studio")

try:
    catalog, store = lake()
    datasets = catalog.datasets()
except Exception as e:  # noqa: BLE001 - catalog down, other lake: say so and stop
    st.error(f"Cannot open the lake: {e}")
    st.caption("Is PostgreSQL running (`docker compose up -d`)? Was `homelake init` run?")
    st.stop()

st.caption(f"lake: {store.location}")
tab_sql, tab_compact, tab_lineage = st.tabs(["SQL", "Compaction", "Lineage"])


# ---- SQL ----------------------------------------------------------------------


def run_sql(query: str) -> dict:
    qs = query_service()
    t = time.perf_counter()
    try:
        table = qs.sql(query)
        error = None
    except Exception as e:  # noqa: BLE001 - shown to the user as is
        table, error = None, str(e)
    return {
        "table": table,
        "error": error,
        "ms": (time.perf_counter() - t) * 1000,
        "skipped": dict(qs.skipped),
    }


with tab_sql:
    with st.expander("Tables"):
        layers = {ds: catalog.layer(ds) or "silver" for ds in datasets}
        rows = [{"name": ds, "kind": layer} for ds, layer in layers.items()]
        for s in federated():
            name = f"{s.name}.*" if s.kind == "postgres" else s.dataset
            rows.append({"name": name, "kind": f"federated ({s.kind})"})
        rows.append({"name": "hl.*", "kind": "catalog (read-only)"})
        st.dataframe(pd.DataFrame(rows), hide_index=True)

    default = (
        f'SELECT * FROM "{datasets[0]}" LIMIT 20' if datasets else "SELECT * FROM hl.snapshots"
    )
    with st.form("sql"):
        query = st.text_area("Query", default, height=140)
        if st.form_submit_button("Run", type="primary"):
            st.session_state.sql_result = run_sql(query)

    res = st.session_state.get("sql_result")
    if res:
        for name, why in res["skipped"].items():
            st.warning(f"Skipped `{name}`: {why}. Queries that do not read it are unaffected.")
        if res["error"]:
            st.error(res["error"])
        else:
            table = res["table"]
            shown = f" (first {MAX_SHOWN} shown)" if table.num_rows > MAX_SHOWN else ""
            st.success(f"{table.num_rows} rows{shown} · {res['ms']:.0f} ms")
            st.dataframe(table.slice(0, MAX_SHOWN).to_pandas(), hide_index=True)


# ---- Compaction ---------------------------------------------------------------


def plan_table(compactor: Compactor, dataset: str) -> pd.DataFrame:
    """The scorer's view of each partition: why it is compacted or left alone."""
    stats = compactor.partition_stats(dataset, catalog.current_snapshot_id(dataset))
    scored = sorted(
        ((p, score(p, compactor.min_small_files, compactor.policy)) for p in stats),
        key=lambda x: x[1],
        reverse=True,
    )
    rows, rank = [], 0
    for p, s in scored:
        if s > 0:
            rank += 1
            decision = f"yes ({rank})"
        elif p.small_files:
            decision = "no: below the minimum"
        else:
            decision = "no: no small files"
        rows.append(
            {
                "partition": p.partition or "(not partitioned)",
                "small files / min": f"{p.small_files} / {compactor.min_small_files}",
                "files": p.total_files,
                "MB": round(p.total_bytes / 1024 / 1024, 2),
                "recent reads": round(p.reads_recent, 1),
                "score": round(s, 1),
                "compact?": decision,
            }
        )
    return pd.DataFrame(rows)


with tab_compact:
    silver = [ds for ds in datasets if catalog.layer(ds) != "gold"]
    loop, job = query_loop(), compact_job()
    if not silver:
        st.info("No silver dataset yet: ingest one first (`homelake ingest`).")
    else:
        c1, c2, c3, c4 = st.columns([2, 1, 1, 1])
        dataset = c1.selectbox("Dataset", silver, key="c_dataset")
        interval = c2.number_input("Query every (ms)", 50, 5000, 250, 50, key="c_interval")
        policy = c3.selectbox("Policy", POLICIES, key="c_policy")
        min_files = c4.number_input("Min. small files", 2, 1000, 5, key="c_min_files")
        compactor = Compactor(catalog, store, cli.settings, int(min_files), policy)

        b1, b2, b3, _ = st.columns([1, 1, 1, 3])
        if b1.button("Start query loop", disabled=loop.running, key="c_start"):
            loop.interval_s = interval / 1000
            loop.start(dataset)
            st.rerun()
        if b2.button("Stop query loop", disabled=not loop.running, key="c_stop"):
            loop.stop()
            st.rerun()
        if b3.button("Compact now", type="primary", disabled=job.running, key="c_compact"):
            job.start(compactor, dataset, loop.event)
            st.rerun()

        @st.fragment(run_every=1.0)
        def live() -> None:
            s = loop.stats()
            if loop.running:
                st.caption(f"Query loop running on `{loop.dataset}`.")
            if job.running:
                st.caption("Compacting…")
            m = st.columns(5)
            m[0].metric("Files", s.files if s.files is not None else "-")
            m[1].metric("Queries", s.queries)
            m[2].metric("Errors", s.errors)
            rows = sorted(s.rows)
            m[3].metric(
                "Row count", rows[0] if len(rows) == 1 else ("-" if not rows else "changed")
            )
            lat = "-" if s.p50_ms is None else f"{s.p50_ms:.0f} / {s.p95_ms:.0f} ms"
            m[4].metric("Latency p50 / p95 (30 s)", lat)
            if len(rows) > 1:
                st.error(f"The row count changed while querying: {', '.join(map(str, rows))}")
            if s.last_error:
                st.error(f"Last query error: {s.last_error}")

            samples = loop.samples()
            if samples:
                df = pd.DataFrame(
                    {
                        "t (s)": [x.t for x in samples],
                        "files": [x.files for x in samples],
                        "latency (ms)": [x.latency_ms for x in samples],
                    }
                ).set_index("t (s)")
                g1, g2 = st.columns(2)
                g1.caption("Files in the current snapshot")
                g1.line_chart(df["files"], height=220)
                g2.caption("Query latency (ms)")
                g2.line_chart(df["latency (ms)"], height=220)

            st.caption("What the compactor would do now")
            st.dataframe(plan_table(compactor, dataset), hide_index=True)

            events = loop.events()
            if events:
                st.caption("Events")
                st.code("\n".join(f"{t:7.1f} s  {text}" for t, text in events), language=None)

        live()


# ---- Lineage ------------------------------------------------------------------


def trace(dataset: str, condition: str, as_of: str, limit: int) -> dict:
    try:
        snap = int(as_of) if as_of.strip() else None
        fed = [s.dataset for s in federated()]
        res = lineage.why(catalog, store, dataset, condition, snap, limit, fed)
        return {"res": res, "error": None, "condition": condition}
    except Exception as e:  # noqa: BLE001 - bad condition, unknown snapshot, files gone...
        return {"res": None, "error": str(e).splitlines()[0], "condition": condition}


def follow(dataset: str, snapshot: int) -> None:
    """Button callback: trace a gold input at the snapshot the gold row was built from.
    The condition is the user's to write: a gold row does not map to input rows."""
    st.session_state.l_dataset = dataset
    st.session_state.l_asof = str(snapshot)
    st.session_state.l_condition = ""
    st.session_state.pop("lineage", None)


def card(title: str, *lines: str) -> None:
    with st.container(border=True):
        st.caption(title)
        for line in lines:
            st.markdown(line)


def when(t) -> str:
    return f"{t.astimezone():%Y-%m-%d %H:%M:%S}" if t else "-"


def show_silver(dataset: str, o: lineage.Origin) -> None:
    st.code("  ".join(f"{k}={v}" for k, v in o.row.items()), language=None)
    c = st.columns(4)
    with c[0]:
        card("Silver file", f"`{o.file}`", f"written by snapshot {o.written} ({o.written_op})")
    if o.ingested is None:
        with c[1]:
            card(
                "Ingest",
                "not recorded: written before ingest ids, then compacted. "
                f"`homelake rebuild {dataset}` adds it",
            )
        return
    with c[1]:
        card("Ingest", f"snapshot {o.ingested} (append)", when(o.ingested_at))
    with c[2]:
        bronze = f"`{o.bronze}`" if o.bronze else "none: database source, rows read live"
        card("Bronze", bronze)
    with c[3]:
        item = f"`{o.item}`" if o.item else "original item not recorded"
        card("Source", f"{o.source} ({o.kind})", item)


def show_gold(origins: list[lineage.Origin]) -> None:
    """A gold snapshot is one file from one refresh: its rows share their lineage."""
    st.dataframe(pd.DataFrame([o.row for o in origins]), hide_index=True)
    o = origins[0]
    c = st.columns(3)
    with c[0]:
        card("Gold file", f"`{o.file}`", f"snapshot {o.written} (refresh), {when(o.written_at)}")
    with c[1], st.container(border=True):
        st.caption("SQL")
        st.code(o.sql or "-", language="sql")
    with c[2], st.container(border=True):
        st.caption("Inputs")
        if not o.inputs:
            st.markdown("no lake dataset")
        for ds, snap in sorted(o.inputs.items()):
            st.button(
                f"Trace {ds} @ {snap}",
                key=f"l_follow_{ds}",
                on_click=follow,
                args=(ds, snap),
            )
        if o.live:
            st.markdown(f"live: {', '.join(o.live)} (federated, no snapshot)")


with tab_lineage:
    if not datasets:
        st.info("No dataset yet: ingest one first (`homelake ingest`).")
    else:
        c1, c2, c3, c4 = st.columns([2, 4, 1, 1])
        l_dataset = c1.selectbox("Dataset", datasets, key="l_dataset")
        condition = c2.text_input("Condition (SQL WHERE)", key="l_condition", placeholder="id = 42")
        as_of = c3.text_input("As of snapshot", key="l_asof", placeholder="current")
        limit = c4.number_input("Max rows", 1, 100, 5, key="l_limit")
        if st.button("Trace", type="primary", key="l_trace"):
            st.session_state.lineage = trace(l_dataset, condition or "true", as_of, int(limit))

        out = st.session_state.get("lineage")
        if out and out["error"]:
            st.error(out["error"])
        elif out:
            res = out["res"]
            if not res.origins:
                st.warning(
                    f"No row of {res.dataset} matches {out['condition']} at snapshot {res.snapshot_id}."
                )
            else:
                st.caption(f"{res.dataset} ({res.layer}), snapshot {res.snapshot_id}")
                if res.layer == "gold":
                    show_gold(res.origins)
                else:
                    for o in res.origins:
                        show_silver(res.dataset, o)
                if res.more:
                    st.caption(f"First {len(res.origins)} matching rows; raise Max rows for more.")
