"""HomeLake Studio: a Streamlit UI that shows the mechanisms working.

Run: homelake studio   (needs: uv sync --extra studio). Listens on localhost only:
the SQL editor can read and write files on this machine.

Tabs: Home shows what the smart-home data says; the others each show a requirement,
so the presentation follows them:
  Home        interpretive charts of the household data (ingested and federated)
  SQL         one editor over the lake, federated sources and the catalog (hl.*),
              now or as of earlier snapshots (time travel)
  Catalog     every dataset with its snapshots and schema versions; gold datasets
              with their SQL and whether an input changed since the last build
  Ingest      add, check and remove sources, and ingest their new items now
  Compaction  a background query loop keeps running while compaction commits:
              file count drops, 0 errors, same row count
  Lineage     a row back to its silver file, ingest, bronze copy and source (or, for
              gold, to the SQL and the input snapshots it was computed from)

Streamlit reruns this script on every click, so long-lived things (catalog, query
loop, compaction job) live in st.cache_resource, and their threads never call st.*.
"""

from __future__ import annotations

import os
import re
import time

import pandas as pd
import streamlit as st

from homelake.compaction.compactor import Compactor
from homelake.compaction.scorer import POLICIES, score
from homelake.connectors import REGISTRY
from homelake.models import SourceSpec
from homelake.platform import cli, dashboard
from homelake.platform.live import CompactJob, IngestJob, QueryLoop
from homelake.platform.sources import (
    add_source,
    infer_kind,
    load_sources,
    parse_option,
    remove_source,
)
from homelake.query import QueryService, gold, lineage

CONFIG = os.getenv("HOMELAKE_CONFIG", "homelake.toml")
MAX_SHOWN = 10_000  # rows sent to the browser


@st.cache_resource
def lake():
    """Catalog + store, opened and checked once (same as the CLI)."""
    return cli._open()


def federated():
    try:
        return [s for s in load_sources(CONFIG) if s.mode in ("federate", "auto")]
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


@st.cache_resource
def ingest_job() -> IngestJob:
    return IngestJob()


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
tab_home, tab_sql, tab_catalog, tab_ingest, tab_compact, tab_lineage = st.tabs(
    ["Home", "SQL", "Catalog", "Ingest", "Compaction", "Lineage"]
)


# ---- Home ---------------------------------------------------------------------


@st.cache_data(show_spinner=False)
def lake_query(sql: str, snapshots: tuple) -> pd.DataFrame:
    """Ingested data: cached until one of its datasets gets a new snapshot."""
    return query_service().sql(sql).to_pandas()


@st.cache_data(ttl=60, show_spinner=False)
def live_query(sql: str) -> pd.DataFrame:
    """Federated data: read in place, at most a minute old."""
    return query_service().sql(sql).to_pandas()


def snaps(*names: str) -> tuple:
    return tuple(catalog.current_snapshot_id(n) if n in datasets else None for n in names)


def chart_row(widths: list[int], charts: list[tuple]) -> None:
    """Charts side by side, then their "Data" tables in a row of their own, so the
    expanders line up whatever each chart's height. A chart is (title, source, fetch,
    draw): a title saying what it shows, its source, and a data table behind it."""
    frames = []
    for col, (title, source, fetch, draw) in zip(st.columns(widths), charts, strict=True):
        with col:
            st.markdown(f"**{title}**")
            st.caption(source)
            try:
                df = fetch()
            except Exception as e:  # noqa: BLE001 - source missing or down: say so, keep the page
                st.info(f"Not available: {str(e).splitlines()[0]}")
                df = None
            if df is not None and df.empty:
                st.info("No rows yet.")
            elif df is not None:
                st.altair_chart(draw(df), use_container_width=True)
            frames.append(df)
    for col, df in zip(st.columns(widths), frames, strict=True):
        if df is not None and not df.empty:
            with col, st.expander("Data"):
                st.dataframe(df, hide_index=True)


with tab_home:
    if "household" not in datasets:
        st.info(
            "No household data yet: `uv run python experiments/datagen.py --real`, "
            "then `uv run homelake ingest`."
        )
    else:
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        # the configured base wins (`homelake studio` sets light); else follow the browser
        base = st.get_option("theme.base") or st.context.theme.type
        theme = dashboard.DARK if base == "dark" else dashboard.LIGHT
        h = snaps("household")
        k = st.columns(4)
        try:
            kpi = lake_query(dashboard.KPI_SQL, h).iloc[0]
            k[0].metric("Energy recorded (MWh)", f"{kpi.kwh / 1000:,.1f}")
            k[1].metric(
                "Days of readings",
                f"{kpi.days:,}",
                help=f"{kpi['first']:%d %b %Y} to {kpi['last']:%d %b %Y}",
            )
        except Exception as e:  # noqa: BLE001
            k[0].metric("Energy recorded (MWh)", "-", help=str(e).splitlines()[0])
        try:
            p_now, p_avg = dashboard.price_now(live_query(dashboard.PRICE_SQL), now)
            k[2].metric(
                "Price now (EUR/MWh)",
                "-" if p_now is None else f"{p_now:.0f}",
                None if p_now is None else f"{p_now - p_avg:+.0f} vs average",
                delta_color="inverse",
                help="Day-ahead price, Portugal (energy_price: API, federated, real)",
            )
        except Exception as e:  # noqa: BLE001
            k[2].metric("Price now (EUR/MWh)", "-", help=str(e).splitlines()[0])
        try:
            state = live_query(dashboard.STATE_SQL)
            k[3].metric(
                "Appliances on",
                f"{int(state.is_on.sum())} of {len(state)}",
                help="home_db: PostgreSQL, federated, synthetic",
            )
        except Exception as e:  # noqa: BLE001
            state = None
            k[3].metric("Appliances on", "-", help=str(e).splitlines()[0])
        if st.button("Refresh live sources", key="h_refresh"):
            live_query.clear()
            st.rerun()

        chart_row(
            [3, 2],
            [
                (
                    "Average power by hour of day, per meter",
                    "household: CSV, ingested, real (UCI, 2006-2010)",
                    lambda: lake_query(dashboard.PROFILE_SQL, h),
                    lambda df: dashboard.profile_chart(df, theme),
                ),
                (
                    "Energy per meter, 2006-2010",
                    "household × meters: CSV, ingested, real",
                    lambda: lake_query(dashboard.ROOMS_SQL, snaps("household", "meters")),
                    lambda df: dashboard.rooms_chart(df, theme),
                ),
            ],
        )
        chart_row(
            [1, 1],
            [
                (
                    "Energy per month",
                    "meter_daily: Parquet, federated, real (UCI, per day); grey: under 28 days",
                    lambda: live_query(dashboard.MONTHLY_SQL),
                    lambda df: dashboard.monthly_chart(df, theme),
                ),
                (
                    "Day-ahead electricity price, Portugal",
                    "energy_price: API, federated, real (Energy-Charts); times in UTC",
                    lambda: live_query(dashboard.PRICE_SQL),
                    lambda df: dashboard.price_chart(df, now, theme),
                ),
            ],
        )
        st.markdown("**Appliance states now**")
        st.caption("home_db.home.device_state: PostgreSQL, federated, synthetic")
        if state is not None:
            st.dataframe(
                state.assign(is_on=state.is_on.map({True: "● on", False: "○ off"})),
                hide_index=True,
                column_config={"is_on": "state", "power_w": "W", "updated_at": "updated"},
            )


# ---- SQL ----------------------------------------------------------------------


def parse_as_of(text: str) -> dict[str, int]:
    """`weather=3, sales=5` (commas or spaces) -> {"weather": 3, "sales": 5}."""
    return cli._parse_as_of([p for p in re.split(r"[,\s]+", text) if p])


def run_sql(query: str, as_of: str = "") -> dict:
    qs = query_service()
    t = time.perf_counter()
    try:
        table = qs.sql(query, parse_as_of(as_of) or None)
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

    if "sql_query" not in st.session_state:
        st.session_state.sql_query = (
            f'SELECT * FROM "{datasets[0]}" LIMIT 20' if datasets else "SELECT * FROM hl.snapshots"
        )

    def use_example() -> None:
        st.session_state.sql_query = dashboard.EXAMPLES[st.session_state.sql_example]

    st.selectbox(
        "Example",
        list(dashboard.EXAMPLES),
        index=None,
        placeholder="Pick an example query (cross-source joins, catalog)",
        key="sql_example",
        on_change=use_example,
    )
    with st.form("sql"):
        query = st.text_area("Query", key="sql_query", height=200)
        as_of = st.text_input(
            "As of (time travel)",
            key="sql_asof",
            placeholder="dataset=snapshot, e.g. weather=3 (empty: current snapshots)",
        )
        if st.form_submit_button("Run", type="primary"):
            st.session_state.sql_result = run_sql(query, as_of)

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


# ---- Catalog ------------------------------------------------------------------


def sources_or_none() -> list[SourceSpec] | None:
    try:
        return load_sources(CONFIG)
    except FileNotFoundError:
        return None


def size(n: int) -> str:
    return f"{n / 1024 / 1024:.1f} MB" if n >= 1024 * 1024 else f"{n / 1024:.1f} KB"


def overview(sources: list[SourceSpec]) -> pd.DataFrame:
    """Datasets in the lake (bronze, silver and gold): snapshots, schema version, files."""
    rows = []
    for ds in datasets:
        snap = catalog.snapshot(ds)
        feeds = [
            f"{s.name} ({s.kind})" for s in sources if s.dataset == ds and s.mode != "federate"
        ]
        rows.append(
            {
                "dataset": ds,
                "layer": catalog.layer(ds) or "silver",
                "sources": ", ".join(feeds) or "-",
                "partitioned by": ", ".join(catalog.partition_by(ds)) or "-",
                "snapshot": snap.snapshot_id,
                "schema version": snap.schema_version,
                "files": len(snap.files),
                "rows": sum(f.row_count for f in snap.files),
                "size": size(sum(f.size_bytes for f in snap.files)),
            }
        )
    return pd.DataFrame(rows)


def federated_table(sources: list[SourceSpec]) -> pd.DataFrame:
    """Federated sources: read in place, so no snapshots, versions or files to show."""
    return pd.DataFrame(
        [
            {
                "query as": f"{s.name}.<schema>.<table>" if s.kind == "postgres" else s.dataset,
                "source": f"{s.name} ({s.kind})",
                "uri": s.uri,
            }
            for s in sources
            if s.mode == "federate" or (s.mode == "auto" and s.dataset not in catalog.promoted())
        ]
    )


def history(dataset: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The same two tables as `homelake history`."""
    qs = query_service()
    name = cli._lit(dataset)
    snaps = qs.sql(
        "SELECT s.snapshot_id AS snapshot, s.parent_id AS parent, s.operation, "
        "s.created_at AS time, s.summary::VARCHAR AS summary "
        "FROM hl.snapshots s JOIN hl.datasets d USING (dataset_id) "
        f"WHERE d.name = {name} ORDER BY s.snapshot_id DESC"
    ).to_pandas()
    versions = qs.sql(
        "SELECT v.version, v.created_at AS time, v.changes::VARCHAR AS changes, "
        "v.columns::VARCHAR AS columns "
        "FROM hl.schema_versions v JOIN hl.datasets d USING (dataset_id) "
        f"WHERE d.name = {name} ORDER BY v.version DESC"
    ).to_pandas()
    return snaps, versions


with tab_catalog:
    sources = sources_or_none() or []
    if not datasets and not sources:
        st.info("The catalog is empty: add a source in the Ingest tab, then ingest it.")
    else:
        if datasets:
            st.caption("In the lake: each ingest or compaction is a snapshot")
            st.dataframe(overview(sources), hide_index=True)
        fed = federated_table(sources)
        if not fed.empty:
            st.caption("Federated: read in place on every query, so always fresh (no snapshots)")
            st.dataframe(fed, hide_index=True)
    if datasets:
        # open on the dataset whose schema evolved most: the history worth showing
        evolved = max(datasets, key=lambda ds: catalog.snapshot(ds).schema_version)
        k_dataset = st.selectbox(
            "Dataset", datasets, index=datasets.index(evolved), key="k_dataset"
        )
        if catalog.layer(k_dataset) == "gold":
            changed = gold.stale(catalog, k_dataset)
            if changed:
                what = ", ".join(
                    f"{ds} (built from {b}, now {'gone' if n is None else n})"
                    for ds, (b, n) in sorted(changed.items())
                )
                st.warning(f"Stale: inputs changed since the last build: {what}.")
            else:
                st.success("Up to date: no input changed since the last build.")
            st.code(gold.definition(catalog, k_dataset), language="sql")
        snaps, versions = history(k_dataset)
        st.caption("Snapshots (newest first): query any of them from the SQL tab, As of")
        st.dataframe(snaps, hide_index=True)
        st.caption("Schema versions")
        st.dataframe(versions, hide_index=True)


# ---- Ingest -------------------------------------------------------------------

KINDS = ["auto", *sorted(REGISTRY)]


def run_ingest(specs: list[SourceSpec]) -> None:
    ingest_job().start(catalog, store, specs, lambda ds: cli._check_files(catalog, store, ds))


def new_source(name, uri, kind, mode, dataset, options, check) -> dict:
    """What `homelake source add` does: infer the kind, check one item, write the toml."""
    try:
        kind, uri = infer_kind(uri.strip(), None if kind == "auto" else kind)
        opts = dict(parse_option(line.strip()) for line in options.splitlines() if line.strip())
        spec = SourceSpec(name.strip(), kind, uri, opts, mode, dataset.strip())
        sample = cli._sample(spec) if check else "not checked"
        add_source(CONFIG, spec)
        return {"ok": f"Added `{spec.name}` ({kind} {uri}, {mode} -> {spec.dataset}). {sample}"}
    except Exception as e:  # noqa: BLE001 - bad uri, name, option or file: shown as is
        return {"error": str(e).splitlines()[0] if str(e) else type(e).__name__}


with tab_ingest:
    ijob = ingest_job()
    sources = sources_or_none()
    if sources is None:
        st.info(f"No {CONFIG} yet: the first source added below creates it.")
        sources = []
    elif not sources:
        st.info(f"{CONFIG} declares no source yet: add one below.")
    else:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "name": s.name,
                        "kind": s.kind,
                        "mode": s.mode,
                        "dataset": s.dataset,
                        "uri": s.uri,
                    }
                    for s in sources
                ]
            ),
            hide_index=True,
        )
    ingestable = [s for s in sources if s.mode in ("ingest", "lazy")]
    if ingestable:
        cols = st.columns(min(len(ingestable) + 1, 6))
        for i, s in enumerate(ingestable):
            if cols[i % len(cols)].button(
                f"Ingest {s.name}", key=f"i_run_{s.name}", disabled=ijob.running
            ):
                run_ingest([s])
                st.rerun()
        if cols[-1].button("Ingest all", type="primary", key="i_run_all", disabled=ijob.running):
            run_ingest(ingestable)
            st.rerun()
        if any(s.kind == "api" for s in ingestable):
            st.caption(
                "API sources call the remote service on every ingest; some answer 429 "
                "(too many requests) to calls a few seconds apart."
            )

    @st.fragment(run_every=1.0)
    def ingest_log() -> None:
        # The fragment reruns alone: once the job ends, rerun the whole page so the
        # Catalog, SQL tables and Compaction see the new snapshots and datasets.
        # Module-level names are shared with the other tabs (Compaction rebinds `job`),
        # so fetch the job here instead of closing over a global.
        job = ingest_job()
        was = st.session_state.get("i_was_running", False)
        st.session_state.i_was_running = job.running
        if was and not job.running:
            st.rerun()
        if job.running:
            st.caption("Ingesting…")
        events = job.events()
        if events:
            st.caption("Events")
            st.code("\n".join(f"{t:7.1f} s  {text}" for t, text in events[-50:]), language=None)

    ingest_log()

    with st.expander("Add source", expanded=not sources), st.form("i_add"):
        c1, c2 = st.columns([1, 3])
        name = c1.text_input("Name", key="i_name", placeholder="sensors")
        uri = c2.text_input(
            "URI",
            key="i_uri",
            placeholder="folder, glob, s3://..., https://..., postgresql://...",
        )
        c3, c4, c5 = st.columns(3)
        kind = c3.selectbox("Kind", KINDS, key="i_kind")
        mode = c4.selectbox("Mode", ["ingest", "federate", "auto", "lazy"], key="i_mode")
        dataset = c5.text_input("Dataset", key="i_dataset", placeholder="(the name)")
        options = st.text_area(
            "Options, one KEY=VALUE per line",
            key="i_options",
            placeholder='partition_by=["room"]',
        )
        check = st.checkbox("Read one item first", value=True, key="i_check")
        if st.form_submit_button("Add", type="primary"):
            st.session_state.i_added = new_source(name, uri, kind, mode, dataset, options, check)
            if "ok" in st.session_state.i_added:
                st.rerun()
    added = st.session_state.get("i_added")
    if added and "error" in added:
        st.error(added["error"])
    elif added:
        st.success(added["ok"])

    if sources:
        with st.expander("Remove source"):
            c1, c2 = st.columns([3, 1])
            gone = c1.selectbox("Source", [s.name for s in sources], key="i_remove")
            if c2.button("Remove", key="i_remove_btn"):
                remove_source(CONFIG, gone)
                st.session_state.i_added = {
                    "ok": f"Removed `{gone}`. Data already ingested stays queryable."
                }
                st.rerun()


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
        most = max(silver, key=lambda ds: len(catalog.snapshot(ds).files))
        dataset = c1.selectbox("Dataset", silver, index=silver.index(most), key="c_dataset")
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
        first = datasets.index("household") if "household" in datasets else 0
        l_dataset = c1.selectbox("Dataset", datasets, index=first, key="l_dataset")
        condition = c2.text_input(
            "Condition (SQL WHERE)",
            key="l_condition",
            placeholder="ts = TIMESTAMP '2008-01-15 08:00:00'  (household) or id = 42",
        )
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
