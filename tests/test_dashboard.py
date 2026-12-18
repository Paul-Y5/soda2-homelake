"""Home tab chart builders: each turns a small frame into a valid Vega-Lite spec."""

import pandas as pd
import pytest

from homelake.platform import dashboard as d


@pytest.mark.parametrize("theme", [d.LIGHT, d.DARK])
def test_charts_build(theme):
    profile = pd.DataFrame({"hour": [0, 1], **{m: [0.1, 0.2] for m in d.METERS}})
    rooms = pd.DataFrame({"meter": d.METERS, "kwh": [4.0, 3.0, 2.0, 1.0]})
    monthly = pd.DataFrame(
        {
            "month": pd.to_datetime(["2007-01-01", "2007-02-01"]),
            "kwh": [900.0, 800.0],
            "days": [31, 10],
        }
    )
    times = pd.date_range("2026-01-01", periods=4, freq="h")
    price = pd.DataFrame({"time": times, "price": [100.0, 120.0, 90.0, 110.0]})
    for chart in (
        d.profile_chart(profile, theme),
        d.rooms_chart(rooms, theme),
        d.monthly_chart(monthly, theme),
        d.price_chart(price, times[1], theme),
    ):
        assert chart.to_dict()["$schema"].startswith("https://vega.github.io/schema/vega-lite/")


def test_meter_colours_follow_the_meter():
    spec = d.profile_chart(pd.DataFrame({"hour": [0], **{m: [0.1] for m in d.METERS}})).to_dict()
    scale = next(
        l["encoding"]["color"]["scale"] for l in spec["layer"] if l["mark"]["type"] == "line"
    )
    assert scale == {"domain": d.METERS, "range": list(d.LIGHT.series)}


def test_price_now():
    times = pd.date_range("2026-01-01", periods=3, freq="h")
    df = pd.DataFrame({"time": times, "price": [10.0, 20.0, 30.0]})
    assert d.price_now(df, times[1] + pd.Timedelta(minutes=30)) == (20.0, 20.0)
    assert d.price_now(df, times[0] - pd.Timedelta(hours=1)) == (None, 20.0)
