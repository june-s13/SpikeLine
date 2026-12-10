"""Chart builders for the dashboard (Altair), kept free of Streamlit so they can be tested
and rendered to images on their own.

Colors follow a validated palette (checked with a CVD/contrast validator, in both modes):
* one series            -> a single hue (blue)
* above/below 50%       -> diverging blue <-> red with a neutral gray midpoint
* two shades of one hue -> blue step 250 / 550 (light) and 600 / 250 (dark)
Text always uses ink colors, never series colors, and every chart has a table view.
"""

from __future__ import annotations

from dataclasses import dataclass

import altair as alt
import pandas as pd

FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'


@dataclass(frozen=True)
class Palette:
    series: str
    pole_high: str  # diverging: above the midpoint
    pole_low: str  # diverging: below the midpoint
    midpoint: str
    shade_light: str
    shade_dark: str
    ink: str
    ink_secondary: str
    grid: str
    axis: str
    surface: str  # page background, used for the 2px gap between adjacent fills


LIGHT = Palette(
    series="#257de0",
    pole_high="#ec4647",
    pole_low="#257de0",
    midpoint="#efefef",
    shade_light="#84b9f3",
    shade_dark="#1b64be",
    ink="#191919",
    ink_secondary="#666666",
    grid="#e7e7e7",
    axis="#c2c2c2",
    surface="#ffffff",
)
DARK = Palette(
    series="#338ced",
    pole_high="#eb6263",
    pole_low="#338ced",
    midpoint="#383838",
    shade_light="#84b9f3",
    shade_dark="#1757ac",
    ink="#efefef",
    ink_secondary="#9c9c9c",
    grid="#303030",
    axis="#474747",
    surface="#0e1117",  # Streamlit's dark page background
)


def palette(dark: bool) -> Palette:
    return DARK if dark else LIGHT


def styled(chart: alt.TopLevelMixin, p: Palette) -> alt.TopLevelMixin:
    """Recessive chrome: hairline grid, secondary-ink labels, no frame, system sans."""
    return (
        chart.configure(background="transparent", font=FONT)
        .configure_axis(
            labelColor=p.ink_secondary,
            titleColor=p.ink_secondary,
            titleFontWeight="normal",
            gridColor=p.grid,
            domainColor=p.axis,
            tickColor=p.axis,
            labelFontSize=12,
            titleFontSize=12,
        )
        .configure_legend(labelColor=p.ink_secondary, titleColor=p.ink_secondary, titleFontWeight="normal")
        .configure_view(strokeWidth=0)
        .configure_title(color=p.ink, fontWeight="normal", anchor="start", subtitleColor=p.ink_secondary)
    )


def map_balance_chart(df: pd.DataFrame, p: Palette) -> alt.TopLevelMixin:
    """Diverging bars: attack round-win rate minus 50%, per map. Red = attack-sided."""
    data = df.assign(delta=df["attack_round_win_rate"] - 0.5)
    data["sided"] = data["delta"].map(lambda d: "Attack-sided" if d > 0 else "Defense-sided")
    height = max(160, 26 * len(data))
    bars = (
        alt.Chart(data)
        .mark_bar(cornerRadiusEnd=4, height=14)
        .encode(
            y=alt.Y("map_name:N", sort=alt.EncodingSortField("delta", order="descending"), title=None),
            x=alt.X(
                "delta:Q",
                title="Attack round-win rate vs 50%",
                axis=alt.Axis(format="+.0%", tickCount=6),
                scale=alt.Scale(domainMid=0),
            ),
            color=alt.Color(
                "sided:N",
                scale=alt.Scale(domain=["Attack-sided", "Defense-sided"], range=[p.pole_high, p.pole_low]),
                legend=alt.Legend(title=None, orient="top"),
            ),
            tooltip=[
                alt.Tooltip("map_name:N", title="Map"),
                alt.Tooltip("attack_round_win_rate:Q", title="Attack round-win rate", format=".1%"),
                alt.Tooltip("games:Q", title="Games", format=","),
            ],
        )
    )
    zero = alt.Chart(pd.DataFrame({"x": [0]})).mark_rule(color=p.axis, strokeWidth=1).encode(x="x:Q")
    return styled((bars + zero).properties(height=height), p)


def reported_vs_inferred_chart(df: pd.DataFrame, p: Palette) -> alt.TopLevelMixin:
    """Dumbbell per map: the source's attack rate vs the validated (inferred) one."""
    long = df.melt(
        id_vars=["map_name", "games"],
        value_vars=["attack_round_win_rate", "attack_round_win_rate_reported"],
        var_name="measure",
        value_name="rate",
    )
    long["measure"] = long["measure"].map(
        {
            "attack_round_win_rate": "Inferred from rounds (validated)",
            "attack_round_win_rate_reported": "Source attacker/defender columns",
        }
    )
    order = df.sort_values("attack_round_win_rate", ascending=False)["map_name"].tolist()
    height = max(160, 26 * len(df))
    base = alt.Chart(long).encode(y=alt.Y("map_name:N", sort=order, title=None))
    rule = base.mark_rule(color=p.axis, strokeWidth=2).encode(x="min(rate):Q", x2="max(rate):Q")
    dots = base.mark_circle(size=110, opacity=1, stroke="white", strokeWidth=2).encode(
        x=alt.X("rate:Q", title="Attack round-win rate", axis=alt.Axis(format=".0%"), scale=alt.Scale(zero=False)),
        color=alt.Color(
            "measure:N",
            scale=alt.Scale(
                domain=["Source attacker/defender columns", "Inferred from rounds (validated)"],
                range=[p.shade_light, p.shade_dark],
            ),
            legend=alt.Legend(title=None, orient="top"),
        ),
        tooltip=[
            alt.Tooltip("map_name:N", title="Map"),
            alt.Tooltip("measure:N", title="Measure"),
            alt.Tooltip("rate:Q", title="Attack round-win rate", format=".1%"),
        ],
    )
    half = alt.Chart(pd.DataFrame({"x": [0.5]})).mark_rule(color=p.axis, strokeWidth=1).encode(x="x:Q")
    return styled((half + rule + dots).properties(height=height), p)


def ranked_bar_chart(
    df: pd.DataFrame,
    category: str,
    value: str,
    p: Palette,
    value_title: str,
    value_format: str = ".0%",
    tooltip_extra: list[alt.Tooltip] | None = None,
) -> alt.TopLevelMixin:
    """Ranked horizontal bars in one hue (one series), largest first."""
    height = max(140, 24 * len(df))
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusEnd=4, height=13, color=p.series)
        .encode(
            y=alt.Y(f"{category}:N", sort="-x", title=None),
            x=alt.X(f"{value}:Q", title=value_title, axis=alt.Axis(format=value_format, tickCount=5)),
            tooltip=[alt.Tooltip(f"{category}:N"), alt.Tooltip(f"{value}:Q", format=value_format)]
            + (tooltip_extra or []),
        )
        .properties(height=height)
    )
    return styled(chart, p)


def economy_heatmap(df: pd.DataFrame, p: Palette) -> alt.TopLevelMixin:
    """Win rate by own buy (rows) vs opponent buy (columns); diverging around 50%."""
    order = ["eco", "half_buy", "full_buy"]
    labels = {"eco": "Eco", "half_buy": "Half buy", "full_buy": "Full buy"}
    data = df[df["buy_type"].isin(order) & df["opponent_buy_type"].isin(order)].copy()
    data["Own buy"] = data["buy_type"].map(labels)
    data["Opponent buy"] = data["opponent_buy_type"].map(labels)
    label_order = [labels[o] for o in order]
    chart = (
        alt.Chart(data)
        .mark_rect(cornerRadius=4, stroke=p.surface, strokeWidth=2)
        .encode(
            y=alt.Y("Own buy:N", sort=label_order, title="Team's buy"),
            x=alt.X("Opponent buy:N", sort=label_order, title="Opponent's buy", axis=alt.Axis(labelAngle=0)),
            color=alt.Color(
                "win_rate:Q",
                title="Round-win rate",
                scale=alt.Scale(domain=[0, 0.5, 1], range=[p.pole_high, p.midpoint, p.pole_low]),
                legend=alt.Legend(format=".0%", orient="right", gradientLength=140),
            ),
            tooltip=[
                alt.Tooltip("Own buy:N"),
                alt.Tooltip("Opponent buy:N"),
                alt.Tooltip("win_rate:Q", title="Round-win rate", format=".1%"),
                alt.Tooltip("rounds:Q", title="Rounds", format=","),
            ],
        )
        .properties(height=220)
    )
    return styled(chart, p)


def trend_line_chart(df: pd.DataFrame, x: str, y: str, p: Palette, y_title: str, y_format: str) -> alt.TopLevelMixin:
    """One series over time: 2px line with markers and a hover tooltip."""
    chart = (
        alt.Chart(df)
        .mark_line(strokeWidth=2, color=p.series, point=alt.OverlayMarkDef(size=64, filled=True, color=p.series))
        .encode(
            x=alt.X(f"{x}:O", title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y(f"{y}:Q", title=y_title, axis=alt.Axis(format=y_format), scale=alt.Scale(zero=False)),
            tooltip=[alt.Tooltip(f"{x}:O"), alt.Tooltip(f"{y}:Q", format=y_format)],
        )
        .properties(height=220)
    )
    return styled(chart, p)
