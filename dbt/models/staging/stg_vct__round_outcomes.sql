-- How each round ended, from each team's perspective (one Win and one Loss row per round).
with source as (
    select * from {{ source('bronze', 'win_loss_methods_round_number') }}
)

select
    {{ game_nk() }}                        as game_nk,
    {{ parse_int('round_number') }}        as round_number,
    {{ team_name('team') }}                as team_name,
    {{ team_name_key('team') }}            as team_name_key,
    {{ clean_text('method') }}             as method,
    lower(trim(outcome)) = 'win'           as won,
    _season                                as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'round_number', 'team',
                 'method', 'outcome']) }}
