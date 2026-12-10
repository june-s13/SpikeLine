-- Infers which side each team started a map on. Sides are not in the source.
-- Every round whose end reason reveals the winner's side is a vote: in rounds 1-12 the
-- revealed side is the starting side, in rounds 13-24 it is the opposite. Overtime is
-- excluded. The majority vote wins, and vote agreement is kept as a confidence score.
-- The result is checked against maps_scores' attack/defense round counts in
-- monitoring/mon_side_inference_accuracy.
with evidence as (
    select
        game_id,
        round_number,
        winner_team_name_key as team_name_key,
        winner_side_evidence as side_this_round
    from {{ ref('int_round_results') }}
    where winner_side_evidence is not null and is_well_formed and round_number <= 24

    union all

    select
        game_id,
        round_number,
        loser_team_name_key,
        case winner_side_evidence when 'attack' then 'defense' else 'attack' end
    from {{ ref('int_round_results') }}
    where winner_side_evidence is not null and is_well_formed and round_number <= 24
),

votes as (
    select
        game_id,
        team_name_key,
        count(*) filter (where (round_number <= 12) = (side_this_round = 'attack')) as votes_attack_start,
        count(*) filter (where (round_number <= 12) <> (side_this_round = 'attack')) as votes_defense_start
    from evidence
    group by game_id, team_name_key
)

select
    game_id,
    team_name_key,
    case
        when votes_attack_start > votes_defense_start then 'attack'
        when votes_defense_start > votes_attack_start then 'defense'
    end as starting_side,
    votes_attack_start,
    votes_defense_start,
    greatest(votes_attack_start, votes_defense_start) * 1.0
        / nullif(votes_attack_start + votes_defense_start, 0) as side_vote_agreement
from votes
