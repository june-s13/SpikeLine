-- Team abbreviation (e.g. 'SEN') to full team name, per season.
with source as (
    select * from {{ source('bronze', 'team_mapping') }}
)

select
    {{ clean_text('abbreviated') }}  as team_abbreviation,
    {{ clean_text('full_name') }}    as team_name,
    {{ name_key('full_name') }}      as team_name_key,
    _season                          as season,
    _source_file,
    _source_row_number
from source
where {{ clean_text('full_name') }} is not null
{{ dedupe_exact(['abbreviated', 'full_name']) }}
