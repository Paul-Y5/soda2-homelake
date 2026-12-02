"""HomeLake: adaptive SQL lakehouse over heterogeneous sources.

Layout (see docs/architecture.md):
    connectors/   read each source format            -> Req. 1
    schema/       detect + classify schema changes   -> Req. 3
    ingestion/    raw -> bronze -> staging -> commit -> Req. 1, 3
    catalog/      PostgreSQL transaction log         -> Req. 5
    query/        unified SQL over pinned snapshots  -> Req. 2, 5
    compaction/   small-file middleware              -> Req. 4, 5
    platform/     CLI + Studio UI (demo platform)    -> "develop a platform"

Comment tags used across the code:
    INNOVATE(#n)  our research contribution; #n = idea number in docs/state-of-art.md
    EXPLORE       open question / alternative worth testing
    TODO          plain implementation work
"""

__version__ = "0.1.0"
