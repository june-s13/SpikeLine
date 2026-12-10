-- One row per tournament stage (e.g. 'Group Stage', 'Playoffs').
select
    stage_id,
    any_value(tournament_id) as tournament_id,
    arg_max(stage_name, season) as stage_name,
    min(season) as season
from {{ ref('stg_vct__tournament_stages') }}
where stage_id is not null
group by stage_id
