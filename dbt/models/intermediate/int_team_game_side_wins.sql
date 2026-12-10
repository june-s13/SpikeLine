-- Regulation rounds won on attack and on defense per team per game, using the inferred
-- sides (int_team_starting_sides). These replace the source's attacker/defender columns,
-- which ground truth shows are swapped in about half of all games (docs/data_quality.md).
with rounds as (
    select
        rr.game_id,
        ss.team_name_key,
        rr.round_number,
        rr.winner_team_name_key = ss.team_name_key as won,
        case
            when rr.round_number <= 12 then ss.starting_side
            when ss.starting_side = 'attack' then 'defense'
            else 'attack'
        end as side
    from {{ ref('int_round_results') }} rr
    join {{ ref('int_team_starting_sides') }} ss using (game_id)
    where rr.round_number <= 24
      and rr.is_well_formed
      and ss.starting_side is not null
)

select
    game_id,
    team_name_key,
    count(*) filter (where won and side = 'attack')  as attack_rounds_won,
    count(*) filter (where won and side = 'defense') as defense_rounds_won,
    count(*) filter (where side = 'attack')          as attack_rounds_played,
    count(*) filter (where side = 'defense')         as defense_rounds_played
from rounds
group by game_id, team_name_key
