-- One row per vlr.gg player ID, labelled with the player's most recent handle.
select
    player_id,
    arg_max(player_name, season)      as player_name,
    min(season)                       as first_season,
    max(season)                       as last_season,
    count(distinct player_name_key)   as handle_variants
from {{ ref('stg_vct__players') }}
where player_id is not null
group by player_id
