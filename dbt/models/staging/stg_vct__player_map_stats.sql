-- Player scoreboards. Grain in the source: series x map x team x player x side, where
-- side is 'both' (full map), 'attack' or 'defend', and Map = 'All Maps' rows are
-- series-level rollups. Both are kept here and split apart in the marts.
with source as (
    select * from {{ source('bronze', 'overview') }}
),

cleaned as (
    select
        {{ game_nk() }}                                 as game_nk,
        {{ match_nk() }}                                as match_nk,
        trim(map) = 'All Maps'                          as is_series_rollup,
        case when trim(map) = 'All Maps' then null else {{ clean_map('map') }} end
                                                        as map_name,
        {{ clean_text('player') }}                      as player_name,
        {{ name_key('player') }}                        as player_name_key,
        {{ team_name('team') }}                         as team_name,
        {{ team_name_key('team') }}                     as team_name_key,
        {{ clean_text('agents') }}                      as agents_raw,
        [{{ clean_agent('a') }} for a in string_split(coalesce(agents, ''), ',')
            if {{ clean_agent('a') }} is not null]      as agents,
        case lower(trim(side))
            when 'both' then 'all'
            when 'attack' then 'attack'
            when 'defend' then 'defense'
        end                                             as side,
        {{ parse_double('rating') }}                    as rating,
        {{ parse_int('average_combat_score') }}         as average_combat_score,
        {{ parse_int('kills') }}                        as kills,
        {{ parse_int('deaths') }}                       as deaths,
        {{ parse_int('assists') }}                      as assists,
        {{ parse_int('kills_deaths_kd') }}              as kill_death_diff,
        {{ parse_pct('kill_assist_trade_survive_pct') }} as kast,
        {{ parse_double('average_damage_per_round') }}  as average_damage_per_round,
        {{ parse_pct('headshot_pct') }}                 as headshot_rate,
        {{ parse_int('first_kills') }}                  as first_kills,
        {{ parse_int('first_deaths') }}                 as first_deaths,
        {{ parse_int('kills_deaths_fkd') }}             as first_kill_death_diff,
        _season                                         as season,
        _source_file,
        _source_row_number,
        -- raw columns kept for exact-duplicate detection
        tournament, stage, match_type, match_name, map, player, team, side as side_raw
    from source
)

select * exclude (tournament, stage, match_type, match_name, map, player, team, side_raw)
from cleaned
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'player', 'team', 'side_raw']) }}
