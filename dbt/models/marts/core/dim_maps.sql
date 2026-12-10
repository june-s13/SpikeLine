-- One row per map in the game registry, with the seasons it appeared in.
select
    map_name,
    min(season)          as first_season,
    max(season)          as last_season,
    count(*)             as games_listed
from {{ ref('int_game_registry') }}
group by map_name
