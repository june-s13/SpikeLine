-- Map balance: share of regulation rounds won by the attacking side, per season, event tier
-- and map. Around 50% is balanced; a map far from it is attack- or defense-sided, which
-- matters for both competitive integrity and how fair the map feels to play.
with games as (
    select g.*, t.event_tier
    from {{ ref('fct_games') }} g
    left join {{ ref('dim_tournaments') }} t using (tournament_id)
    -- Inferred, round-level splits only (the source's attacker/defender columns are swapped
    -- in about half of all games), and only where the split adds up to the final score.
    where g.team_a_attack_rounds is not null
      and g.team_b_attack_rounds is not null
      and g.team_a_attack_rounds + g.team_a_defense_rounds + g.team_a_overtime_rounds = g.team_a_rounds
      and g.team_b_attack_rounds + g.team_b_defense_rounds + g.team_b_overtime_rounds = g.team_b_rounds
)

select
    season,
    coalesce(event_tier, 'Unknown')                                       as event_tier,
    map_name,
    count(*)                                                              as games,
    sum(team_a_attack_rounds + team_b_attack_rounds)                      as attack_rounds_won,
    sum(team_a_defense_rounds + team_b_defense_rounds)                    as defense_rounds_won,
    sum(team_a_attack_rounds + team_b_attack_rounds) * 1.0
        / nullif(sum(team_a_attack_rounds + team_b_attack_rounds
                     + team_a_defense_rounds + team_b_defense_rounds), 0) as attack_round_win_rate,
    -- What the source's own (unreliable) split would have claimed, kept for comparison.
    sum(team_a_attack_rounds_reported + team_b_attack_rounds_reported) * 1.0
        / nullif(sum(team_a_attack_rounds_reported + team_b_attack_rounds_reported
                     + team_a_defense_rounds_reported + team_b_defense_rounds_reported), 0)
                                                                          as attack_round_win_rate_reported,
    avg(went_to_overtime::int)                                            as overtime_rate,
    avg(total_rounds)                                                     as avg_total_rounds,
    avg(round_margin)                                                     as avg_round_margin,
    median(duration_seconds) / 60.0                                       as median_duration_minutes
from games
group by season, coalesce(event_tier, 'Unknown'), map_name
