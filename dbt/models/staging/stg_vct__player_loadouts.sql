-- Per-player loadout per round (2023 onward). Used here as ground truth for which side
-- each team played each round, to validate side inference (monitoring/mon_side_validation).
with source as (
    select * from {{ source('bronze', 'player_loadouts') }}
)

select
    {{ game_nk(match_name='match') }}            as game_nk,
    {{ parse_int('round') }}                     as round_number,
    {{ team_name('team') }}                      as team_name,
    {{ team_name_key('team') }}                  as team_name_key,
    {{ clean_text('player') }}                   as player_name,
    case lower(trim(side)) when 'attack' then 'attack' when 'defense' then 'defense'
                           when 'defend' then 'defense' end as side,
    {{ clean_agent('agent') }}                   as agent_name,
    {{ parse_double('credits_spent') }}          as credits_spent,
    {{ parse_double('credits_remaining') }}      as credits_remaining,
    {{ clean_text('armor') }}                    as armor,
    {{ clean_text('weapon') }}                   as weapon,
    _season                                      as season,
    _source_file,
    _source_row_number
from source
