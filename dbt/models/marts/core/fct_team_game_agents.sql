-- Grain: one row per agent per team per game (five per team-game). Bridge table for agent meta.
select
    {{ surrogate_key(['c.team_game_id', 'u.agent_name']) }} as team_game_agent_id,
    c.team_game_id,
    c.game_id,
    c.tournament_id,
    c.season,
    c.map_name,
    c.team_name,
    c.team_id,
    u.agent_name,
    a.role,
    c.won
from {{ ref('fct_team_compositions') }} c, unnest(c.agents) as u(agent_name)
left join {{ ref('dim_agents') }} a on a.agent_name = u.agent_name
