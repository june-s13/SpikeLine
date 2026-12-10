-- Grain: one row per pick or ban in a series' map veto, numbered in draft order.
select
    {{ surrogate_key(['m.match_id', 'd._source_row_number', 'd.season']) }} as draft_action_id,
    m.match_id,
    m.tournament_id,
    d.season,
    row_number() over (partition by m.match_id order by d._source_row_number) as action_number,
    d.team_name,
    tl.team_id,
    d.action,
    d.map_name
from {{ ref('stg_vct__draft_actions') }} d
join {{ ref('int_match_registry') }} m
  on m.match_nk = d.match_nk and not m.is_ambiguous_nk
left join {{ ref('int_team_lookup') }} tl
  on tl.season = d.season and tl.team_name_key = d.team_name_key
