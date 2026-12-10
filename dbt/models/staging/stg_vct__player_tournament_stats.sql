-- vlr.gg's own per-player aggregates, used only to reconcile our aggregates (accuracy).
-- Three schema versions: v1 (2021-22) has one total row per player; v2/v3 (2023+) add
-- agent, map (and from 2024 side) breakdowns, with 'All Agents' / 'All Maps' / 'Both'
-- rows as the totals.
with source as (
    select * from {{ source('bronze', 'players_stats') }}
)

select
    {{ clean_text('tournament') }}           as tournament_name,
    {{ clean_text('stage') }}                as stage_name,
    {{ clean_text('match_type') }}           as match_type,
    {{ clean_text('player') }}               as player_name,
    {{ name_key('player') }}                 as player_name_key,
    {{ clean_text('teams') }}                as teams_raw,
    {{ parse_int('rounds_played') }}         as rounds_played,
    {{ parse_int('kills') }}                 as kills,
    {{ parse_int('deaths') }}                as deaths,
    {{ parse_int('assists') }}               as assists,
    {{ parse_int('first_kills') }}           as first_kills,
    {{ parse_int('first_deaths') }}          as first_deaths,
    {{ parse_fraction_part('clutches_won_played', 1) }} as clutches_won,
    {{ parse_fraction_part('clutches_won_played', 2) }} as clutches_played,
    (
        _schema_version = 'v1'
        or (trim(agent) = 'All Agents' and trim(map) = 'All Maps' and coalesce(trim(side), 'Both') = 'Both')
    )                                        as is_player_total,
    (trim(stage) = 'All Stages' or trim(match_type) = 'All Match Types') as is_scope_rollup,
    _schema_version                          as schema_version,
    _season                                  as season,
    _source_file,
    _source_row_number
from source
