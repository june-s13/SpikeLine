-- Team economy per round. Loadout values exist only from 2023. Buy-type labels changed
-- taxonomy between 2022 and 2023, so the conformed buy_type is derived here (see
-- macros/classification.sql) and the source label is kept as buy_type_source.
with source as (
    select * from {{ source('bronze', 'eco_rounds') }}
)

select
    {{ game_nk() }}                                 as game_nk,
    {{ clean_map('map') }}                          as map_name,
    {{ parse_int('round_number') }}                 as round_number,
    {{ team_name('team') }}                         as team_name,
    {{ team_name_key('team') }}                     as team_name_key,
    {{ parse_double('loadout_value') }}             as loadout_value,
    {{ parse_double('remaining_credits') }}         as remaining_credits,
    {{ clean_text('type') }}                        as buy_type_source,
    {{ conformed_buy_type('type', parse_int('round_number')) }} as buy_type,
    case when _season <= {{ var('legacy_economy_last_season') }} then 'legacy' else 'modern' end
                                                    as buy_type_taxonomy,
    lower(trim(outcome)) = 'win'                    as won,
    _season                                         as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'round_number', 'team',
                 'loadout_value', 'remaining_credits', 'type', 'outcome']) }}
