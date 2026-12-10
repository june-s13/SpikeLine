-- Validates attack/defense attribution three ways, per season:
--   inference_vs_ground_truth  : inferred side per team-round vs the side recorded in
--                                player_loadouts (2023+). Should be ~100%.
--   reported_split_vs_ground_truth : the source's maps_scores attacker/defender round
--                                counts vs counts rebuilt from ground-truth sides.
--   reported_split_vs_inference : the same source split vs counts from inferred sides
--                                (all seasons).
-- Known issue: the reported split agrees only about half the time (it is swapped in
-- roughly 47% of games), which is why marts use the inferred split.
with truth as (
    select game_nk, round_number, team_name_key, any_value(side) as side
    from {{ ref('stg_vct__player_loadouts') }}
    where side is not null
    group by game_nk, round_number, team_name_key
    having count(distinct side) = 1
),

inferred as (
    select g.game_nk, r.game_id, r.season, r.round_number, lower(r.team_name) as team_name_key, r.side, r.won
    from {{ ref('fct_team_rounds') }} r
    join {{ ref('int_game_registry') }} g using (game_id)
    where r.side is not null
),

round_check as (
    select i.season, (i.side = t.side) as agrees
    from inferred i
    join truth t using (game_nk, round_number, team_name_key)
),

truth_split as (
    select i.game_id, i.season, i.team_name_key,
           count(*) filter (where t.side = 'attack' and i.won)  as attack_wins,
           count(*) filter (where t.side = 'defense' and i.won) as defense_wins
    from inferred i
    join truth t using (game_nk, round_number, team_name_key)
    where i.round_number <= 24
    group by all
),

reported as (
    select game_id, lower(team_a_name) as team_name_key,
           team_a_attack_rounds_reported as attack_wins, team_a_defense_rounds_reported as defense_wins,
           team_a_attack_rounds as inferred_attack_wins, team_a_defense_rounds as inferred_defense_wins
    from {{ ref('fct_games') }}
    union all
    select game_id, lower(team_b_name),
           team_b_attack_rounds_reported, team_b_defense_rounds_reported,
           team_b_attack_rounds, team_b_defense_rounds
    from {{ ref('fct_games') }}
),

checks as (
    select season, 'inference_vs_ground_truth' as check_name, 'team_round' as unit,
           count(*) as compared, count(*) filter (where agrees) as agreeing
    from round_check
    group by season

    union all
    select ts.season, 'reported_split_vs_ground_truth', 'team_game',
           count(*), count(*) filter (where r.attack_wins = ts.attack_wins and r.defense_wins = ts.defense_wins)
    from truth_split ts
    join reported r using (game_id, team_name_key)
    where r.attack_wins is not null
    group by ts.season

    union all
    select g.season, 'reported_split_vs_inference', 'team_game',
           count(*), count(*) filter (where r.attack_wins = r.inferred_attack_wins
                                        and r.defense_wins = r.inferred_defense_wins)
    from reported r
    join {{ ref('fct_games') }} g using (game_id)
    where r.attack_wins is not null and r.inferred_attack_wins is not null
    group by g.season
)

select
    season,
    check_name,
    unit,
    compared,
    agreeing,
    agreeing * 1.0 / nullif(compared, 0) as agreement_rate
from checks
