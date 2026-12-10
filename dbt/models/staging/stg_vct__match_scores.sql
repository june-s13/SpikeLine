-- Series results (one row per match).
with source as (
    select * from {{ source('bronze', 'scores') }}
)

select
    {{ match_nk() }}                     as match_nk,
    {{ clean_text('tournament') }}       as tournament_name,
    {{ clean_text('stage') }}            as stage_name,
    {{ clean_text('match_type') }}       as match_type,
    {{ clean_text('match_name') }}       as match_name,
    {{ team_name('team_a') }}            as team_a_name,
    {{ team_name_key('team_a') }}        as team_a_name_key,
    {{ team_name('team_b') }}            as team_b_name,
    {{ team_name_key('team_b') }}        as team_b_name_key,
    {{ parse_int('team_a_score') }}      as team_a_maps_won,
    {{ parse_int('team_b_score') }}      as team_b_maps_won,
    {{ clean_text('match_result') }}     as match_result,
    -- 'Paper Rex won' -> 'Paper Rex'
    nullif(trim(regexp_replace({{ clean_text('match_result') }}, '\s+won$', '', 'i')), '')
                                         as reported_winner_name,
    _season                              as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'team_a', 'team_b',
                 'team_a_score', 'team_b_score', 'match_result']) }}
