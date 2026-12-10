-- One row per match_id with its natural key. A natural key that maps to more than one
-- match_id is flagged ambiguous and excluded from fact joins, which would fan out.
with matches as (
    select
        match_id,
        match_nk,
        any_value(tournament_id)   as tournament_id,
        any_value(stage_id)        as stage_id,
        any_value(tournament_name) as tournament_name,
        any_value(stage_name)      as stage_name,
        any_value(match_type)      as match_type,
        any_value(match_name)      as match_name,
        min(season)                as season
    from {{ ref('stg_vct__match_games') }}
    where match_id is not null
    group by match_id, match_nk
)

select
    *,
    count(*) over (partition by match_nk) > 1 as is_ambiguous_nk
from matches
