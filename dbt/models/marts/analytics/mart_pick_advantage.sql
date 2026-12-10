-- Map veto advantage: how often the team that picked a map wins it, per season, tier and map.
select
    g.season,
    coalesce(t.event_tier, 'Unknown')            as event_tier,
    g.map_name,
    count(*) filter (where g.pick_type = 'team_pick')                    as picked_games,
    count(*) filter (where g.pick_type = 'team_pick' and g.picked_by_team_won) as picker_wins,
    avg(g.picked_by_team_won::int) filter (where g.pick_type = 'team_pick')     as picker_win_rate,
    count(*) filter (where g.pick_type = 'decider')                      as decider_games
from {{ ref('fct_games') }} g
left join {{ ref('dim_tournaments') }} t using (tournament_id)
where g.pick_type in ('team_pick', 'decider')
group by all
