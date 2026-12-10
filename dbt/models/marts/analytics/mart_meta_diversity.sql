-- Meta health per tournament (2023 onward). A healthy competitive meta has many viable
-- agents and compositions; a solved meta funnels every team into the same picks.
--   effective_agent_count: exp(Shannon entropy) of the agent pick distribution, i.e. how
--     many equally popular agents would produce the same diversity (Hill number, q = 1).
--   top_composition_share: share of team-games using the single most common composition.
with picks as (
    select season, tournament_id, agent_name, count(*) as picks
    from {{ ref('fct_team_game_agents') }}
    group by season, tournament_id, agent_name
),

totals as (
    select season, tournament_id, sum(picks) as total_picks, count(*) as agents_used
    from picks
    group by season, tournament_id
),

entropy as (
    select p.season, p.tournament_id,
           -sum((p.picks * 1.0 / t.total_picks) * ln(p.picks * 1.0 / t.total_picks)) as shannon_entropy
    from picks p
    join totals t using (season, tournament_id)
    group by p.season, p.tournament_id
),

compositions as (
    select season, tournament_id, composition_key, count(*) as uses
    from {{ ref('fct_team_compositions') }}
    group by season, tournament_id, composition_key
),

composition_stats as (
    select season, tournament_id,
           sum(uses)                  as team_games,
           count(*)                   as distinct_compositions,
           max(uses) * 1.0 / sum(uses) as top_composition_share
    from compositions
    group by season, tournament_id
)

select
    c.season,
    c.tournament_id,
    t.tournament_name,
    t.event_tier,
    t.region,
    c.team_games,
    tot.agents_used,
    exp(e.shannon_entropy)                              as effective_agent_count,
    c.distinct_compositions,
    c.distinct_compositions * 1.0 / c.team_games        as composition_variety_ratio,
    c.top_composition_share
from composition_stats c
join totals tot using (season, tournament_id)
join entropy e using (season, tournament_id)
left join {{ ref('dim_tournaments') }} t using (tournament_id)
