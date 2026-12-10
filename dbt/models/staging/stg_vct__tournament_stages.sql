-- One row per (tournament, stage, match type) from the ID registry.
with source as (
    select * from {{ source('bronze', 'tournaments_stages_match_types_ids') }}
)

select
    {{ parse_bigint('tournament_id') }}   as tournament_id,
    {{ clean_text('tournament') }}        as tournament_name,
    {{ parse_bigint('stage_id') }}        as stage_id,
    {{ clean_text('stage') }}             as stage_name,
    {{ parse_bigint('match_type_id') }}   as match_type_id,
    {{ clean_text('match_type') }}        as match_type,
    _season                               as season,
    _source_file,
    _source_row_number
from source
-- The scraper adds 'All Stages' / 'All Match Types' rollup rows without IDs; they are not entities.
where coalesce(trim(stage), '') <> 'All Stages'
  and coalesce(trim(match_type), '') <> 'All Match Types'
{{ dedupe_exact(['tournament_id', 'tournament', 'stage_id', 'stage', 'match_type_id', 'match_type']) }}
