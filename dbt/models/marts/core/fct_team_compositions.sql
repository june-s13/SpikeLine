-- Grain: one row per team per game: the five agents played (2023 onward).
with comps as (
    select
        {{ surrogate_key(['c.game_id', 'c.team_name_key']) }} as team_game_id,
        c.*,
        g.match_id,
        g.tournament_id
    from {{ ref('stg_vct__team_compositions') }} c
    join {{ ref('int_game_registry') }} g using (game_id)
    qualify count(*) over (partition by c.game_id, c.team_name_key) = 1
),

roles as (
    select
        c.team_game_id,
        count(*) filter (where a.role = 'duelist')    as duelists,
        count(*) filter (where a.role = 'initiator')  as initiators,
        count(*) filter (where a.role = 'controller') as controllers,
        count(*) filter (where a.role = 'sentinel')   as sentinels
    from comps c, unnest(c.agents) as u(agent_name)
    left join {{ ref('dim_agents') }} a on a.agent_name = u.agent_name
    group by c.team_game_id
)

select
    c.team_game_id,
    c.game_id,
    c.match_id,
    c.tournament_id,
    c.season,
    c.map_name,
    c.team_name,
    tl.team_id,
    c.opponent_name                    as opponent_team_name,
    c.won,
    c.agents,
    array_to_string(c.agents, ',')     as composition_key,
    len(c.agents)                      as agent_count,
    r.duelists,
    r.initiators,
    r.controllers,
    r.sentinels
from comps c
left join roles r using (team_game_id)
left join {{ ref('int_team_lookup') }} tl
  on tl.season = c.season and tl.team_name_key = c.team_name_key
