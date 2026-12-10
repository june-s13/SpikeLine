"""VCT competitive game health dashboard.

Reads only published gold Parquet (lake/gold) and the streaming snapshots, never the
warehouse file, so it never blocks a pipeline run. Start with:

    streamlit run dashboard/app.py
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from charts import (
    economy_heatmap,
    map_balance_chart,
    palette,
    ranked_bar_chart,
    reported_vs_inferred_chart,
    trend_line_chart,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKE = Path(os.environ.get("VCT_LAKE_DIR", PROJECT_ROOT / "lake"))
GOLD = LAKE / "gold"
REPORTS = Path(os.environ.get("VCT_REPORTS_DIR", PROJECT_ROOT / "reports"))
TOP_TIERS = ["Champions", "Masters", "VCT League"]

st.set_page_config(page_title="VCT game health", layout="wide")


def is_dark() -> bool:
    try:
        return st.context.theme.type == "dark"
    except AttributeError:
        return False


P = palette(is_dark())


def table(name: str) -> str:
    """SQL reference to a published gold table, e.g. table('core.fct_games')."""
    schema, model = name.split(".")
    return f"read_parquet('{(GOLD / schema / f'{model}.parquet').as_posix()}')"


@st.cache_data(ttl=300, show_spinner=False)
def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    con = duckdb.connect()
    try:
        return con.execute(sql, list(params)).df()
    finally:
        con.close()


def chart(c: alt.TopLevelMixin) -> None:
    st.altair_chart(c, width="stretch", theme=None)


def table_view(df: pd.DataFrame, label: str = "Table view") -> None:
    with st.expander(label):
        st.dataframe(df, hide_index=True, width="stretch")


# --------------------------------------------------------------------- guard
if not (GOLD / "_catalog.json").exists():
    st.title("VCT game health")
    st.warning(
        f"No published data found in `{GOLD}`. Run the pipeline first:\n\n"
        "```\nvct run\n```\n\nor set `VCT_LAKE_DIR` to the lake folder."
    )
    st.stop()

catalog = json.loads((GOLD / "_catalog.json").read_text(encoding="utf-8"))
seasons = query(f"select distinct season from {table('core.fct_games')} order by season desc")["season"].tolist()

# --------------------------------------------------------------------- header + filters
st.title("VCT competitive game health")
st.caption(
    f"Valorant Champions Tour {min(seasons)}-{max(seasons)}, from the Kaggle VCT dataset. "
    f"Gold published {catalog['published_at'][:16].replace('T', ' ')} UTC; "
    f"data quality status: **{(catalog.get('dq_status') or 'unknown').upper()}**."
)
f1, f2, _ = st.columns([1, 2, 3])
season = f1.selectbox("Season", seasons, index=0)
tiers = f2.multiselect(
    "Event tier",
    ["Champions", "Masters", "VCT League", "Qualifier", "Challengers", "Third-party"],
    default=TOP_TIERS,
)
tier_list = tiers or TOP_TIERS
tier_sql = ", ".join(f"'{t}'" for t in tier_list)

tabs = st.tabs(["Overview", "Map balance", "Agent meta", "Economy", "Players", "Data health", "Live"])

# --------------------------------------------------------------------- overview
with tabs[0]:
    kpi = query(
        f"""
        select count(distinct g.match_id) as series, count(*) as games, sum(g.total_rounds) as rounds,
               avg(g.went_to_overtime::int) as overtime_rate, median(g.duration_seconds) / 60 as median_minutes
        from {table("core.fct_games")} g
        join {table("core.dim_tournaments")} t using (tournament_id)
        where g.season = ? and t.event_tier in ({tier_sql})""",
        (season,),
    ).iloc[0]
    players = query(
        f"""select count(distinct player_id) as n from {table("core.fct_player_games")} p
            join {table("core.dim_tournaments")} t using (tournament_id)
            where p.season = ? and t.event_tier in ({tier_sql})""",
        (season,),
    ).iloc[0]["n"]
    c = st.columns(5)
    c[0].metric("Series", f"{int(kpi['series'] or 0):,}")
    c[1].metric("Maps played", f"{int(kpi['games'] or 0):,}")
    c[2].metric("Rounds", f"{int(kpi['rounds'] or 0):,}")
    c[3].metric("Players", f"{int(players or 0):,}")
    c[4].metric("Maps to overtime", f"{(kpi['overtime_rate'] or 0):.0%}")

    st.subheader("Maps going to overtime, by season")
    st.caption("Share of maps that reached 12-12. Closer maps mean more tense rounds for players and viewers.")
    ot = query(
        f"""select g.season::varchar as season, avg(g.went_to_overtime::int) as overtime_rate, count(*) as games
            from {table("core.fct_games")} g join {table("core.dim_tournaments")} t using (tournament_id)
            where t.event_tier in ({tier_sql}) group by 1 order by 1"""
    )
    chart(trend_line_chart(ot, "season", "overtime_rate", P, "Maps reaching overtime", ".0%"))
    table_view(ot)

# --------------------------------------------------------------------- map balance
with tabs[1]:
    st.subheader(f"Attack vs defense balance per map, {season}")
    st.caption(
        "Share of regulation rounds won by the attacking side. 50% is balanced. Sides are inferred "
        "from how rounds ended and validated against player loadouts (100% agreement)."
    )
    bal = query(
        f"""select map_name, sum(games) as games,
                   sum(attack_rounds_won) * 1.0 / sum(attack_rounds_won + defense_rounds_won) as attack_round_win_rate,
                   sum(games * attack_round_win_rate_reported) / sum(games) as attack_round_win_rate_reported
            from {table("analytics.mart_map_side_balance")}
            where season = ? and event_tier in ({tier_sql})
            group by map_name having sum(games) >= 5 order by attack_round_win_rate desc""",
        (season,),
    )
    if bal.empty:
        st.info("No maps with at least 5 games for this selection.")
    else:
        chart(map_balance_chart(bal, P))
        table_view(bal)
        st.subheader("Why the source's own split cannot be used")
        st.caption(
            "The dataset's attacker/defender round columns are swapped in about half of all games, "
            "which pulls every map toward 50% and hides real imbalance."
        )
        chart(reported_vs_inferred_chart(bal, P))

# --------------------------------------------------------------------- agent meta
with tabs[2]:
    if season < 2023:
        st.info("Per-game team compositions exist from 2023 onward. Pick 2023 or later.")
    else:
        maps = query(
            f"select distinct map_name from {table('analytics.mart_agent_meta')} where season = ? order by 1",
            (season,),
        )["map_name"].tolist()
        map_choice = st.selectbox("Map", ["All maps", *maps])
        where_map = "" if map_choice == "All maps" else "and map_name = ?"
        params = (season,) if map_choice == "All maps" else (season, map_choice)
        meta = query(
            f"""with m as (select * from {table("analytics.mart_agent_meta")} where season = ? {where_map})
                select agent_display_name as agent, any_value(role) as role, sum(picks) as picks,
                       sum(picks) * 1.0 / (select sum(team_games) from (select distinct season, map_name,
                           team_games from m)) as pick_rate,
                       sum(wins) * 1.0 / sum(picks) as win_rate
                from m group by agent_display_name order by pick_rate desc limit 15""",
            params,
        )
        left, right = st.columns(2)
        with left:
            st.subheader(f"Most picked agents, {season}")
            st.caption("Share of team-games in which the agent was played (top 15).")
            chart(
                ranked_bar_chart(
                    meta,
                    "agent",
                    "pick_rate",
                    P,
                    "Pick rate",
                    tooltip_extra=[
                        alt.Tooltip("role:N", title="Role"),
                        alt.Tooltip("win_rate:Q", title="Win rate", format=".1%"),
                        alt.Tooltip("picks:Q", title="Team-games", format=","),
                    ],
                )
            )
            table_view(meta)
        with right:
            div = query(
                f"""select tournament_name as tournament, effective_agent_count, distinct_compositions,
                           top_composition_share, team_games
                    from {table("analytics.mart_meta_diversity")}
                    where season = ? and event_tier in ({tier_sql}) order by effective_agent_count desc""",
                (season,),
            )
            st.subheader("Meta diversity by tournament")
            st.caption(
                "Effective number of agents (exp of the entropy of pick shares): how many equally "
                "popular agents would give the same variety. Higher is a more open meta."
            )
            if div.empty:
                st.info("No tournaments for this selection.")
            else:
                chart(ranked_bar_chart(div, "tournament", "effective_agent_count", P, "Effective agents", ".1f"))
                table_view(div)

# --------------------------------------------------------------------- economy
with tabs[3]:
    eco = query(
        f"""select buy_type, opponent_buy_type, sum(rounds) as rounds, sum(rounds_won) * 1.0 / sum(rounds) as win_rate
            from {table("analytics.mart_economy_matchups")}
            where season = ? and event_tier in ({tier_sql})
            group by all""",
        (season,),
    )
    upset = eco[(eco["buy_type"] == "eco") & (eco["opponent_buy_type"] == "full_buy")]
    c = st.columns(3)
    if not upset.empty:
        c[0].metric("Eco rounds won against a full buy", f"{upset.iloc[0]['win_rate']:.1%}")
        c[1].metric("Rounds in that matchup", f"{int(upset.iloc[0]['rounds']):,}")
    pistol = eco[(eco["buy_type"] == "pistol")]
    if not pistol.empty:
        c[2].metric("Pistol rounds", f"{int(pistol['rounds'].sum()) // 2:,}")
    st.subheader(f"Round-win rate by buy matchup, {season}")
    st.caption(
        "Rows are the team's buy, columns the opponent's. Red cells are below 50%, blue above. "
        + (
            "2021-2022 buy types come from legacy labels (half/full split at 20k credits, 18k from 2023)."
            if season <= 2022
            else ""
        )
    )
    if eco.empty:
        st.info("No economy data for this selection.")
    else:
        chart(economy_heatmap(eco, P))
        table_view(eco.sort_values(["buy_type", "opponent_buy_type"]))

# --------------------------------------------------------------------- players
with tabs[4]:
    st.subheader(f"Player leaderboard, {season}")
    st.caption(
        "Players with a resolved vlr.gg ID and at least 10 maps, all events. Rating, ACS and ADR are "
        "round-weighted. Handles shared by several players are excluded rather than merged."
    )
    lb = query(
        f"""select rating_rank as rank, player_name as player, primary_team_name as team, games, rating,
                   average_combat_score as acs, kd_ratio as kd, average_damage_per_round as adr, kast,
                   first_kills_per_round as fk_per_round, clutches_won, aces, most_played_agent as top_agent
            from {table("analytics.mart_player_season_stats")} where season = ? and rating is not null
            order by rating_rank limit 50""",
        (season,),
    )
    st.dataframe(
        lb,
        hide_index=True,
        width="stretch",
        column_config={
            "rating": st.column_config.NumberColumn(format="%.2f"),
            "acs": st.column_config.NumberColumn("ACS", format="%.0f"),
            "kd": st.column_config.NumberColumn("K/D", format="%.2f"),
            "adr": st.column_config.NumberColumn("ADR", format="%.0f"),
            "kast": st.column_config.NumberColumn("KAST", format="percent"),
            "fk_per_round": st.column_config.NumberColumn("FK/round", format="%.3f"),
        },
    )

# --------------------------------------------------------------------- data health
with tabs[5]:
    report_path = REPORTS / "dq_report.json"
    report = json.loads(report_path.read_text(encoding="utf-8")) if report_path.exists() else None
    side = query(
        f"""select check_name, sum(agreeing) * 1.0 / sum(compared) as agreement
            from {table("monitoring.mon_side_validation")} group by 1"""
    ).set_index("check_name")["agreement"]
    recon = query(f"select avg(is_match::int) as m from {table('monitoring.mon_player_totals_reconciliation')}")
    c = st.columns(4)
    if report:
        t = report["totals"]
        c[0].metric("Latest DQ run", report["overall_status"].upper(), f"{t['fail']} fail · {t['warn']} warn")
    c[1].metric("Inferred sides vs ground truth", f"{side.get('inference_vs_ground_truth', float('nan')):.1%}")
    c[2].metric("Source side split vs ground truth", f"{side.get('reported_split_vs_ground_truth', float('nan')):.1%}")
    c[3].metric("Player totals matching vlr.gg", f"{recon.iloc[0]['m']:.1%}")

    st.subheader("Entity resolution by season")
    st.caption("Share of source rows that survive joining to IDs. A drop means a broken key or a renamed entity.")
    res = query(f"select season, check_name, rate from {table('monitoring.mon_key_resolution')}")
    pivot = res.pivot_table(index="check_name", columns="season", values="rate").reset_index()
    pivot.columns = [str(c) for c in pivot.columns]
    st.dataframe(
        pivot,
        hide_index=True,
        width="stretch",
        column_config={str(s): st.column_config.NumberColumn(format="percent") for s in res["season"].unique()},
    )
    if report:
        st.subheader("Open warnings and failures")
        problems = pd.DataFrame([c for c in report["checks"] if c["status"] != "pass"])
        if problems.empty:
            st.success("No warnings or failures in the latest run.")
        else:
            st.dataframe(
                problems[["status", "layer", "dimension", "check_name", "target", "observed", "details"]],
                hide_index=True,
                width="stretch",
            )
    corrections = query(f"select * from {table('monitoring.mon_entity_corrections')}")
    if not corrections.empty:
        st.subheader("Reviewed entity corrections")
        st.dataframe(corrections, hide_index=True, width="stretch")


# --------------------------------------------------------------------- live
with tabs[6]:
    st.subheader("Live scoreboard (Kafka replay)")
    st.caption(
        "Fed by `vct stream consume`. Start the demo with `make stream` (Docker) or replay to a file "
        "with `vct stream produce --out events.jsonl` and `vct stream consume --source-file events.jsonl`."
    )

    @st.fragment(run_every=3)
    def live_panel() -> None:
        games_path = LAKE / "streaming" / "live_games.parquet"
        if not games_path.exists():
            st.info("No live snapshot yet. Start the producer and consumer.")
            return
        live = pd.read_parquet(games_path)
        if live.empty:
            st.info("The consumer is running but has not received events yet.")
            return
        st.dataframe(
            live[
                [
                    "status",
                    "tournament",
                    "map_name",
                    "team_a",
                    "team_a_score",
                    "team_b_score",
                    "team_b",
                    "rounds_played",
                    "eco_upsets",
                    "highlights",
                    "updated_at",
                ]
            ],
            hide_index=True,
            width="stretch",
        )
        hl_path = LAKE / "streaming" / "live_highlights.parquet"
        if hl_path.exists():
            hl = pd.read_parquet(hl_path)
            if not hl.empty:
                st.caption("Latest highlights")
                st.dataframe(hl.sort_values("sequence", ascending=False).head(15), hide_index=True, width="stretch")

    live_panel()
