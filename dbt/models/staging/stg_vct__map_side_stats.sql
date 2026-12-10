-- The scraper's own attack/defense win percentages per map and aggregation scope.
-- Used only to reconcile our inferred map balance (monitoring/mon_map_balance_reconciliation).
with source as (
    select * from {{ source('bronze', 'maps_stats') }}
)

select
    {{ clean_text('tournament') }}                         as tournament_name,
    {{ clean_text('stage') }}                              as stage_name,
    {{ clean_text('match_type') }}                         as match_type,
    case when trim(map) = 'All Maps' then null else {{ clean_map('map') }} end as map_name,
    {{ parse_int('total_maps_played') }}                   as maps_played,
    {{ parse_pct('attacker_side_win_percentage') }}        as attack_round_win_rate,
    {{ parse_pct('defender_side_win_percentage') }}        as defense_round_win_rate,
    (trim(stage) = 'All Stages' and trim(match_type) = 'All Match Types') as is_tournament_total,
    _season                                                as season,
    _source_file,
    _source_row_number
from source
