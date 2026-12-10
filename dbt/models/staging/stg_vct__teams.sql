-- Team name to vlr.gg team ID, per season.
with source as (
    select * from {{ source('bronze', 'teams_ids') }}
)

select
    {{ parse_bigint('team_id') }}  as team_id,
    {{ clean_text('team') }}       as team_name,
    {{ name_key('team') }}         as team_name_key,
    _season                        as season,
    _source_file,
    _source_row_number
from source
where {{ clean_text('team') }} is not null
{{ dedupe_exact(['team', 'team_id']) }}
