-- Game (map) registry: the authority for match_id and game_id.
-- Since 2023 the registry also lists maps that were never played (for example the unused
-- third map of a 2-0 series); those have no rows in maps_scores.
with source as (
    select * from {{ source('bronze', 'tournaments_stages_matches_games_ids') }}
)

select
    {{ parse_bigint('game_id') }}         as game_id,
    {{ parse_bigint('match_id') }}        as match_id,
    {{ parse_bigint('tournament_id') }}   as tournament_id,
    {{ parse_bigint('stage_id') }}        as stage_id,
    {{ clean_text('tournament') }}        as tournament_name,
    {{ clean_text('stage') }}             as stage_name,
    {{ clean_text('match_type') }}        as match_type,
    {{ clean_text('match_name') }}        as match_name,
    {{ clean_map('map') }}                as map_name,
    {{ match_nk() }}                      as match_nk,
    {{ game_nk() }}                       as game_nk,
    _season                               as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'game_id', 'match_id']) }}
