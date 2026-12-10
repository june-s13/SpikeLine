-- Map veto actions. The source has no sequence column: the draft order is the row order
-- within each series, preserved in bronze as _source_row_number. action_number is
-- assigned in fct_draft_actions, after duplicates are removed.
with source as (
    select * from {{ source('bronze', 'draft_phase') }}
)

select
    {{ match_nk() }}                  as match_nk,
    {{ team_name('team') }}           as team_name,
    {{ team_name_key('team') }}       as team_name_key,
    lower(trim(action))               as action,
    {{ clean_map('map') }}            as map_name,
    _season                           as season,
    _source_file,
    _source_row_number
from source
{{ dedupe_exact(['tournament', 'stage', 'match_type', 'match_name', 'team', 'action', 'map']) }}
