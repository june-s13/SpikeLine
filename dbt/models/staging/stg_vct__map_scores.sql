-- Round score per map, with attack, defense and overtime splits.
with source as (
    select * from {{ source('bronze', 'maps_scores') }}
)

select
    {{ game_nk() }}                               as game_nk,
    {{ match_nk() }}                              as match_nk,
    {{ clean_map('map') }}                        as map_name,
    {{ team_name('team_a') }}                     as team_a_name,
    {{ team_name_key('team_a') }}                 as team_a_name_key,
    {{ parse_int('team_a_score') }}               as team_a_rounds,
    {{ parse_int('team_a_attacker_score') }}      as team_a_attack_rounds,
    {{ parse_int('team_a_defender_score') }}      as team_a_defense_rounds,
    {{ parse_int('team_a_overtime_score') }}      as team_a_overtime_rounds,
    {{ team_name('team_b') }}                     as team_b_name,
    {{ team_name_key('team_b') }}                 as team_b_name_key,
    {{ parse_int('team_b_score') }}               as team_b_rounds,
    {{ parse_int('team_b_attacker_score') }}      as team_b_attack_rounds,
    {{ parse_int('team_b_defender_score') }}      as team_b_defense_rounds,
    {{ parse_int('team_b_overtime_score') }}      as team_b_overtime_rounds,
    {{ clean_text('duration') }}                  as duration_raw,
    {{ parse_duration_seconds('duration') }}      as duration_seconds,
    _season                                       as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'team_a', 'team_a_score',
                 'team_a_attacker_score', 'team_a_defender_score', 'team_a_overtime_score', 'team_b',
                 'team_b_score', 'team_b_attacker_score', 'team_b_defender_score',
                 'team_b_overtime_score', 'duration']) }}
