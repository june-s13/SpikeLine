-- Internal consistency: a player's per-map kills summed over a series should equal the
-- source's own 'All Maps' rollup row for that series.
with per_map as (
    select g.match_id, lower(s.team_name) as team_name_key, s.player_name_key,
           sum(s.kills) as kills_summed, sum(s.deaths) as deaths_summed
    from {{ ref('stg_vct__player_map_stats') }} s
    join {{ ref('int_game_registry') }} g on g.game_nk = s.game_nk and not g.is_ambiguous_nk
    where not s.is_series_rollup and s.side = 'all'
    group by all
),

rollup as (
    select m.match_id, m.season, lower(s.team_name) as team_name_key, s.player_name_key,
           s.kills as kills_rollup, s.deaths as deaths_rollup
    from {{ ref('stg_vct__player_map_stats') }} s
    join {{ ref('int_match_registry') }} m on m.match_nk = s.match_nk and not m.is_ambiguous_nk
    where s.is_series_rollup and s.side = 'all'
)

select
    r.season,
    r.match_id,
    r.team_name_key,
    r.player_name_key,
    p.kills_summed,
    r.kills_rollup,
    p.deaths_summed,
    r.deaths_rollup,
    coalesce(p.kills_summed = r.kills_rollup and p.deaths_summed = r.deaths_rollup, false) as is_match
from rollup r
join per_map p using (match_id, team_name_key, player_name_key)
where r.kills_rollup is not null
