-- Grain: one row per player per game (full-map scoreboard, both sides combined).
-- Per-side splits live in fct_player_game_sides. Never add the two together.
with stats as (
    select *
    from {{ ref('stg_vct__player_map_stats') }}
    where not is_series_rollup
      and side = 'all'
),

games as (
    select r.game_id, r.game_nk, r.match_id, r.tournament_id, g.season, g.map_name,
           g.team_a_name, g.team_b_name, g.winner_team_name, g.total_rounds
    from {{ ref('int_game_registry') }} r
    join {{ ref('fct_games') }} g using (game_id)
    where not r.is_ambiguous_nk
)

select
    -- Exact handle in the key: handles that differ only by case can be different people.
    {{ surrogate_key(['g.game_id', 's.team_name_key', 's.player_name']) }} as player_game_id,
    g.game_id,
    g.match_id,
    g.tournament_id,
    g.season,
    g.map_name,
    pl.player_id,
    s.player_name,
    coalesce(pl.resolution_status, 'unknown')                 as player_id_status,
    tl.team_id,
    s.team_name,
    case
        when lower(g.team_a_name) = s.team_name_key then g.team_b_name
        when lower(g.team_b_name) = s.team_name_key then g.team_a_name
    end                                                       as opponent_team_name,
    case when g.winner_team_name is not null
         then lower(g.winner_team_name) = s.team_name_key end as won,
    s.agents[1]                                               as agent_name,
    len(s.agents)                                             as agents_listed,
    g.total_rounds                                            as rounds_played,
    s.rating,
    s.average_combat_score,
    s.kills,
    s.deaths,
    s.assists,
    s.kill_death_diff,
    s.kast,
    s.average_damage_per_round,
    s.headshot_rate,
    s.first_kills,
    s.first_deaths,
    s.first_kill_death_diff
from stats s
join games g on g.game_nk = s.game_nk
left join {{ ref('int_player_lookup') }} pl
       on pl.season = s.season and pl.player_name_key = s.player_name_key
left join {{ ref('int_team_lookup') }} tl
       on tl.season = s.season and tl.team_name_key = s.team_name_key
