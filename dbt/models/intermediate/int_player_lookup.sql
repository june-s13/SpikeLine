-- Resolves (season, player handle) to a vlr.gg player_id.
-- Scoreboards carry only handles, and handles are not unique: in 2021, 259 handles map to
-- several IDs. Resolution is exact within a season; anything else is marked ambiguous
-- instead of guessed, because a wrong ID silently merges two people's careers.
with ids as (
    select distinct season, player_name_key, player_id
    from {{ ref('stg_vct__players') }}
    where player_id is not null
)

select
    season,
    player_name_key,
    case when count(distinct player_id) = 1 then min(player_id) end as player_id,
    case when count(distinct player_id) = 1 then 'resolved' else 'ambiguous' end as resolution_status,
    count(distinct player_id) as candidate_ids
from ids
group by season, player_name_key
