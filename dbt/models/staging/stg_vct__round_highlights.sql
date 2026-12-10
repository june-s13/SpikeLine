-- Multi-kill and clutch highlights. NOT a complete kill feed: single kills are absent,
-- and a clutch's kills are listed once per highlight type (e.g. once as '3k' and once
-- as '1v3'). Never count rows here as kills; use the player scoreboards.
with source as (
    select * from {{ source('bronze', 'rounds_kills') }}
)

select
    {{ game_nk() }}                                 as game_nk,
    {{ parse_int('round_number') }}                 as round_number,
    {{ team_name('eliminator_team') }}              as eliminator_team_name,
    {{ team_name_key('eliminator_team') }}          as eliminator_team_name_key,
    {{ clean_text('eliminator') }}                  as eliminator_name,
    {{ name_key('eliminator') }}                    as eliminator_name_key,
    {{ clean_agent('eliminator_agent') }}           as eliminator_agent,
    {{ team_name('eliminated_team') }}              as eliminated_team_name,
    {{ clean_text('eliminated') }}                  as eliminated_name,
    {{ clean_agent('eliminated_agent') }}           as eliminated_agent,
    lower(trim(kill_type))                          as highlight_type,
    case
        when lower(trim(kill_type)) similar to '[2-5]k' then 'multikill'
        when lower(trim(kill_type)) similar to '1v[1-5]' then 'clutch'
    end                                             as highlight_category,
    case
        when lower(trim(kill_type)) similar to '[2-5]k' then try_cast(left(trim(kill_type), 1) as integer)
        when lower(trim(kill_type)) similar to '1v[1-5]' then try_cast(right(trim(kill_type), 1) as integer)
    end                                             as highlight_size,
    _season                                         as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'map', 'round_number',
                 'eliminator_team', 'eliminator', 'eliminated_team', 'eliminated', 'kill_type']) }}
