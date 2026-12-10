-- Grain: one row per player per game per side (attack or defense).
with stats as (
    select *
    from {{ ref('stg_vct__player_map_stats') }}
    where not is_series_rollup
      and side in ('attack', 'defense')
),

games as (
    select r.game_id, r.game_nk, r.match_id, g.season, g.map_name
    from {{ ref('int_game_registry') }} r
    join {{ ref('fct_games') }} g using (game_id)
    where not r.is_ambiguous_nk
)

select
    {{ surrogate_key(['g.game_id', 's.team_name_key', 's.player_name', 's.side']) }} as player_game_side_id,
    {{ surrogate_key(['g.game_id', 's.team_name_key', 's.player_name']) }}           as player_game_id,
    g.game_id,
    g.match_id,
    g.season,
    g.map_name,
    pl.player_id,
    s.player_name,
    s.team_name,
    s.side,
    s.agents[1] as agent_name,
    s.rating,
    s.average_combat_score,
    s.kills,
    s.deaths,
    s.assists,
    s.kast,
    s.average_damage_per_round,
    s.headshot_rate,
    s.first_kills,
    s.first_deaths
from stats s
join games g on g.game_nk = s.game_nk
left join {{ ref('int_player_lookup') }} pl
       on pl.season = s.season and pl.player_name_key = s.player_name_key
