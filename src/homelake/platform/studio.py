"""HomeLake Studio — Streamlit UI that *shows* the mechanisms working.

Run: homelake studio   (needs: pip install -e '.[studio]')

Pages (each one = one requirement, so the presentation follows the tabs):
  1. SQL        one editor, joins across sources; dataset picker with AS OF snapshot
  2. Sources    declared sources, mode (ingest/federate), last seen, quarantine list
  3. Schema     version timeline per dataset + classified diff (add/widen/drop/...)
  4. Storage    files per partition (histogram of sizes), small-file count over time
  5. Compaction live: run a cycle, watch file count drop while a query loop keeps running
"""

from __future__ import annotations

import streamlit as st

st.set_page_config(page_title="HomeLake Studio", layout="wide")
st.title("HomeLake Studio")

tab_sql, tab_src, tab_schema, tab_storage, tab_compact = st.tabs(
    ["SQL", "Sources", "Schema", "Storage", "Compaction"]
)

with tab_sql:
    query = st.text_area("SQL", "SELECT * FROM hl.snapshots ORDER BY created_at DESC LIMIT 20")
    if st.button("Run"):
        # TODO: QueryService(...).sql(query) -> st.dataframe(table.to_pandas())
        # INNOVATE: show the plan provenance — which sources/files/snapshot each
        # dataset in the query was read from (lineage per query, Req. "integration").
        st.info("Not wired yet.")

with tab_src:
    st.caption("TODO: list hl.sources + hl.quarantine")
    # INNOVATE(#4): when a rename is detected with low confidence, ask here
    # ("is `cust_id` the same as `customer_id`?") and store the mapping.

with tab_schema:
    st.caption("TODO: timeline of hl.schema_versions with coloured change kinds")

with tab_storage:
    st.caption("TODO: file-size histogram per partition from hl.data_files")

with tab_compact:
    st.caption("TODO: button 'run compaction cycle' + live chart (files, p95 latency, errors)")
    # This tab is the demo of Req. 5: a background query loop shows 0 errors and
    # identical row counts while compaction commits.
