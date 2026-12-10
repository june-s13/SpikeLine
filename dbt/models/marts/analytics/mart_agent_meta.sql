-- Agent meta per season and map (2023 onward): how often each agent is picked and how
-- often teams playing it win. picks and team_games are kept so rates can be re-aggregated
-- correctly (sum(picks) / sum(team_games)), never by averaging rates.
with team_games as (
    select season, map_name, count(*) as team_games
    from {{ ref('fct_team_compositions') }}
    group by season, map_name
),

agent_picks as (
    select season, map_name, agent_name, any_value(role) as role,
           count(*) as picks, sum(won::int) as wins
    from {{ ref('fct_team_game_agents') }}
    group by season, map_name, agent_name
)

select
    a.season,
    a.map_name,
    a.agent_name,
    d.display_name                           as agent_display_name,
    a.role,
    a.picks,
    a.wins,
    t.team_games,
    a.picks * 1.0 / nullif(t.team_games, 0) as pick_rate,
    a.wins * 1.0 / nullif(a.picks, 0)       as win_rate
from agent_picks a
join team_games t using (season, map_name)
left join {{ ref('dim_agents') }} d using (agent_name)
