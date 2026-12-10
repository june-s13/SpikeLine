-- Five-agent team compositions per game (schema v2, 2023 onward). The 2021-2022 file (v1)
-- is pre-aggregated per team, map and agent with no game grain, so it is not unioned here.
with source as (
    select * from {{ source('bronze', 'teams_picked_agents') }}
    where _schema_version = 'v2'
)

select
    {{ parse_bigint('game_id') }}              as game_id,
    {{ clean_map('map') }}                     as map_name,
    {{ team_name('team') }}                    as team_name,
    {{ team_name_key('team') }}                as team_name_key,
    {{ team_name('opponent') }}                as opponent_name,
    lower(trim(result)) = 'win'                as won,
    list_sort([a for a in [{{ clean_agent('agent_1') }}, {{ clean_agent('agent_2') }},
                           {{ clean_agent('agent_3') }}, {{ clean_agent('agent_4') }},
                           {{ clean_agent('agent_5') }}] if a is not null])
                                               as agents,
    _season                                    as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['game_id', 'team', 'opponent', 'result', 'agent_1', 'agent_2', 'agent_3', 'agent_4', 'agent_5']) }}
