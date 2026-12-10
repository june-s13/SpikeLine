-- One row per tournament, with an event tier and region derived from naming conventions.
with base as (
    select
        tournament_id,
        arg_max(tournament_name, season) as tournament_name,
        min(season)                      as season,
        count(distinct stage_id)         as stage_count
    from {{ ref('stg_vct__tournament_stages') }}
    where tournament_id is not null
    group by tournament_id
)

select
    tournament_id,
    tournament_name,
    season,
    {{ event_tier('tournament_name', 'season') }}      as event_tier,
    {{ event_region('tournament_name') }}              as region,
    {{ event_tier('tournament_name', 'season') }} in ('Champions', 'Masters') as is_international,
    -- Franchised VCT (2023+) and pre-2023 Champions Tour international events.
    {{ event_tier('tournament_name', 'season') }} in ('Champions', 'Masters', 'VCT League') as is_top_tier,
    stage_count
from base
