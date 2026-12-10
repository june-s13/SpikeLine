-- One row per game_id (a map within a series) with its natural key.
-- Registry rows without a map ('TBD' or blank) are dropped: they cannot be joined to anything.
with games as (
    select *
    from {{ ref('stg_vct__match_games') }}
    where game_id is not null
      and map_name is not null
    qualify row_number() over (partition by game_id order by season, _source_row_number) = 1
)

select
    game_id,
    game_nk,
    match_id,
    match_nk,
    tournament_id,
    stage_id,
    tournament_name,
    stage_name,
    match_type,
    match_name,
    map_name,
    season,
    count(*) over (partition by game_nk) > 1 as is_ambiguous_nk
from games
