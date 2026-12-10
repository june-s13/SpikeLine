-- Economy matchups: how often a team wins a round given its own buy and the opponent's.
-- Upset rates (an eco beating a full buy) show how swingy and comeback-friendly rounds are.
-- Every round appears once from each team's perspective, so (eco vs full_buy) and
-- (full_buy vs eco) are complementary rows.
select
    r.season,
    r.buy_type_taxonomy,
    coalesce(t.event_tier, 'Unknown')       as event_tier,
    r.buy_type,
    r.opponent_buy_type,
    count(*)                                as rounds,
    sum(r.won::int)                         as rounds_won,
    avg(r.won::int)                         as win_rate,
    avg(r.loadout_value)                    as avg_loadout_value,
    avg(r.opponent_loadout_value)           as avg_opponent_loadout_value
from {{ ref('fct_team_rounds') }} r
left join {{ ref('dim_tournaments') }} t using (tournament_id)
where r.opponent_buy_type is not null
  and r.buy_type is not null
group by all
