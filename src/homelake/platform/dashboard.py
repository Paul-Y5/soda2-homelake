"""Home tab of the Studio: what the smart-home data says, one chart per question.

Every chart names its source and whether it is ingested or federated, real or
synthetic, so the dashboard also shows the platform at work. Queries go through the
same QueryService as the SQL tab; the builders here turn their results into Altair
charts and know nothing about Streamlit, so they can be tested alone.

Colours: the four meters take the first four slots of a categorical palette in a
fixed order (colour follows the meter, never its rank), stepped separately for light
and dark mode and checked for colour-vision deficiency (worst adjacent pair: CVD
dE 11.8 light / 11.1 dark, normal vision 23.8 / 21.1). In light mode three slots sit
below 3:1 contrast on white, so every chart has a legend, a tooltip and a data table.
Text never takes a series colour.
"""

from __future__ import annotations

from dataclasses import dataclass

import altair as alt
import pandas as pd

METERS = ["water heater + AC", "kitchen", "laundry room", "rest of the house"]


@dataclass(frozen=True)
class Theme:
    series: tuple[str, str, str, str]  # one per meter, in METERS order
    surface: str  # ring around dots
    text: str
    text2: str  # secondary text: annotations
    grid: str  # hairline, one step off the surface
    muted: str  # context marks: partial months, the average


LIGHT = Theme(
    ("#257de0", "#f47230", "#00b894", "#f2a600"),
    "#ffffff",
    "#191919",
    "#666666",
    "#e6e6e6",
    "#b8b8b8",
)
DARK = Theme(
    ("#338ced", "#e76624", "#00a888", "#d28e05"),
    "#0e1117",
    "#efefef",
    "#9c9c9c",
    "#2a2d36",
    "#5c5f68",
)

# SQL over the datasets declared in homelake.toml (see experiments/datagen.py --real).
PROFILE_SQL = """
SELECT hour(ts) AS hour,
       avg(climate_wh) * 60 / 1000 AS "water heater + AC",
       avg(kitchen_wh) * 60 / 1000 AS kitchen,
       avg(laundry_wh) * 60 / 1000 AS "laundry room",
       avg(other_wh) * 60 / 1000 AS "rest of the house"
FROM household GROUP BY 1 ORDER BY 1
"""
ROOMS_SQL = """
SELECT m.room AS meter, sum(u.wh) / 1000 AS kwh
FROM household UNPIVOT (wh FOR meter IN (kitchen_wh, laundry_wh, climate_wh, other_wh)) u
JOIN meters m ON m.meter = u.meter
GROUP BY 1 ORDER BY 2 DESC
"""
KPI_SQL = """
SELECT sum(active_power_kw) / 60 AS kwh, count(DISTINCT CAST(ts AS DATE)) AS days,
       min(ts) AS first, max(ts) AS last
FROM household
"""
MONTHLY_SQL = """
SELECT date_trunc('month', day) AS month, sum(total_kwh) AS kwh, count(*) AS days
FROM meter_daily GROUP BY 1 ORDER BY 1
"""
PRICE_SQL = "SELECT time, price FROM energy_price ORDER BY time"
STATE_SQL = """
SELECT device, room, is_on, power_w, updated_at
FROM home_db.home.device_state ORDER BY room, device
"""


def _style(chart, t: Theme, height: int):
    """Recessive axes: hairline solid grid, no domain line, no ticks."""
    return (
        chart.properties(height=height, background="transparent")
        .configure_axis(
            gridColor=t.grid,
            gridWidth=1,
            domain=False,
            ticks=False,
            labelPadding=6,
            labelColor=t.text2,
            titleColor=t.text2,
        )
        .configure_view(strokeWidth=0)
        .configure_legend(
            orient="top",
            title=None,
            symbolType="stroke",
            symbolStrokeWidth=2,
            labelColor=t.text,
            columns=2,
            labelLimit=0,
        )
    )


def _dot(chart, t: Theme, color: str | None = None):
    """End/hover marker: >= 8px, filled, with a 2px ring in the surface colour."""
    kw = {"color": color} if color else {}
    return chart.mark_point(filled=True, size=72, stroke=t.surface, strokeWidth=2, opacity=1, **kw)


def profile_chart(df: pd.DataFrame, t: Theme = LIGHT):
    """Average power by hour of day, one line per meter, with a crosshair tooltip."""
    long = df.melt("hour", var_name="meter", value_name="kw")
    color = alt.Color("meter:N", scale=alt.Scale(domain=METERS, range=list(t.series)), sort=METERS)
    x = alt.X(
        "hour:Q",
        title="hour of day",
        scale=alt.Scale(domain=[0, 23]),
        axis=alt.Axis(values=list(range(0, 24, 3))),
    )
    hover = alt.selection_point(fields=["hour"], nearest=True, on="pointerover", empty=False)
    lines = (
        alt.Chart(long)
        .mark_line(strokeWidth=2, strokeCap="round", strokeJoin="round")
        .encode(x=x, y=alt.Y("kw:Q", title="average kW"), color=color)
    )
    rule = (
        alt.Chart(df)
        .mark_rule(color=t.muted)
        .encode(
            x="hour:Q",
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[alt.Tooltip("hour:Q", title="hour")]
            + [alt.Tooltip(f"{m}:Q", title=f"{m} (kW)", format=".2f") for m in METERS],
        )
        .add_params(hover)
    )
    dots = _dot(alt.Chart(long), t).encode(
        x="hour:Q",
        y="kw:Q",
        color=color,
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
    )
    return _style(alt.layer(lines, rule, dots), t, 260)


def rooms_chart(df: pd.DataFrame, t: Theme = LIGHT):
    """Energy per meter, ranked horizontal bars in one hue, value at the tip."""
    bars = (
        alt.Chart(df)
        .mark_bar(size=18, color=t.series[0], cornerRadiusEnd=4)
        .encode(
            # room on the right for the value at the tip of the longest bar
            x=alt.X(
                "kwh:Q",
                title="kWh",
                axis=alt.Axis(format="~s"),
                scale=alt.Scale(domain=[0, float(df["kwh"].max()) * 1.25], nice=False),
            ),
            y=alt.Y("meter:N", sort="-x", title=None, axis=alt.Axis(labelColor=t.text)),
            tooltip=[alt.Tooltip("meter:N"), alt.Tooltip("kwh:Q", title="kWh", format=",.0f")],
        )
    )
    labels = bars.mark_text(align="left", dx=4, color=t.text).encode(
        text=alt.Text("kwh:Q", format=",.0f")
    )
    # as tall as the profile chart beside it (260 + its legend)
    return _style(bars + labels, t, 300).configure_axisY(grid=False)


def monthly_chart(df: pd.DataFrame, t: Theme = LIGHT):
    """Energy per month; partial months (under 28 days of data) in the muted grey.

    Each bar spans its own month minus a small gap, so widths stay right at any size.
    """
    month = pd.to_datetime(df["month"])
    df = df.assign(
        complete=df["days"] >= 28,
        start=month + pd.Timedelta(days=3),
        end=month + pd.offsets.MonthBegin(1) - pd.Timedelta(days=3),
    )
    bars = (
        alt.Chart(df)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=alt.X("start:T", title=None, axis=alt.Axis(format="%Y", tickCount="year")),
            x2="end:T",
            y=alt.Y("kwh:Q", title="kWh"),
            y2=alt.datum(0),  # ranged x needs an explicit baseline
            color=alt.condition("datum.complete", alt.value(t.series[0]), alt.value(t.muted)),
            tooltip=[
                alt.Tooltip("month:T", title="month", format="%b %Y"),
                alt.Tooltip("kwh:Q", title="kWh", format=",.0f"),
                alt.Tooltip("days:Q", title="days with data"),
            ],
        )
    )
    return _style(bars, t, 220)


def price_chart(df: pd.DataFrame, now: pd.Timestamp, t: Theme = LIGHT):
    """Day-ahead price as a step line, the average as a muted rule, a rule at now."""
    avg = df["price"].mean()
    hover = alt.selection_point(fields=["time"], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(df).encode(x=alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M")))
    line = base.mark_line(strokeWidth=2, color=t.series[0], interpolate="step-after").encode(
        y=alt.Y("price:Q", title="EUR/MWh")
    )
    points = (
        _dot(base, t, t.series[0])
        .encode(
            y="price:Q",
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip("time:T", title="time (UTC)", format="%d %b %H:%M"),
                alt.Tooltip("price:Q", title="EUR/MWh", format=".1f"),
            ],
        )
        .add_params(hover)
    )
    ref = pd.DataFrame({"y": [avg], "t": [df["time"].min()]})
    mean = alt.Chart(ref).mark_rule(color=t.muted, strokeWidth=1).encode(y="y:Q")
    mean_label = (
        alt.Chart(ref)
        .mark_text(align="left", dy=-7, color=t.text2)
        .encode(x="t:T", y="y:Q", text=alt.value(f"average {avg:.0f}"))
    )
    layers = [mean, mean_label, line, points]
    if df["time"].min() <= now <= df["time"].max():
        at = pd.DataFrame({"t": [now]})
        layers += [
            alt.Chart(at).mark_rule(color=t.text, strokeWidth=1).encode(x="t:T"),
            alt.Chart(at)
            .mark_text(align="left", dx=4, baseline="top", y=2, color=t.text)
            .encode(x="t:T", text=alt.value("now")),
        ]
    return _style(alt.layer(*layers), t, 220)


def price_now(df: pd.DataFrame, now: pd.Timestamp) -> tuple[float | None, float]:
    """The price of the slot that contains `now` (None if out of range) and the average."""
    past = df[df["time"] <= now]
    return (None if past.empty else float(past["price"].iloc[-1])), float(df["price"].mean())


# Example queries for the SQL tab: one click shows a cross-source join.
EXAMPLES = {
    "Energy and cost per room (real readings × real meters × synthetic tariffs)": """\
SELECT m.room, round(sum(u.wh) / 1000) AS kwh, round(sum(u.wh * t.cents_kwh) / 100000) AS eur
FROM household UNPIVOT (wh FOR meter IN (kitchen_wh, laundry_wh, climate_wh, other_wh)) u
JOIN meters m ON m.meter = u.meter
JOIN tariffs t ON t.hour = hour(u.ts)
GROUP BY 1 ORDER BY kwh DESC""",
    "Should the water heater run now? (federated PostgreSQL, Parquet, API + ingested CSV)": """\
WITH p AS (SELECT max_by(price, time) FILTER (WHERE time <= now() AT TIME ZONE 'UTC') AS now_mwh,
                  avg(price) AS avg_mwh FROM energy_price),
     d AS (SELECT round(avg(climate_kwh), 1) AS kwh_day FROM meter_daily),
     h AS (SELECT round(avg(climate_wh) * 60 / 1000, 2) AS kwh_hour FROM household
           WHERE hour(ts) = hour(now()))
SELECT s.device, s.is_on, round(p.now_mwh, 1) AS eur_mwh_now, round(p.avg_mwh, 1) AS eur_mwh_avg,
       d.kwh_day, h.kwh_hour,
       CASE WHEN p.now_mwh <= p.avg_mwh THEN 'run it now' ELSE 'wait for a cheaper hour' END AS advice
FROM home_db.home.device_state s, p, d, h WHERE s.device = 'water heater'""",
    "Outdoor weather and air quality, last 24 h (two ingested APIs)": """\
SELECT w.time, w.temperature_2m, w.relative_humidity_2m, a.pm2_5, a.european_aqi
FROM weather w JOIN air_quality a USING (time)
WHERE w.time <= now() AT TIME ZONE 'UTC' ORDER BY w.time DESC LIMIT 24""",
    "Files per dataset and schema version (data + catalog)": """\
SELECT d.name AS dataset, f.schema_version, count(*) AS files,
       round(sum(f.size_bytes) / 1024 / 1024, 2) AS mb
FROM hl.data_files f JOIN hl.datasets d USING (dataset_id)
WHERE f.removed_snapshot IS NULL GROUP BY 1, 2 ORDER BY 1, 2""",
}
