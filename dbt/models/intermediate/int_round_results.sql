-- One row per (game, round): who won and how the round ended, plus the side each team was
-- on when the end reason reveals it (a detonation means the winner attacked; a defuse or
-- time-out means the winner defended; an elimination reveals nothing).
with outcomes as (
    select o.*, g.game_id
    from {{ ref('stg_vct__round_outcomes') }} o
    join {{ ref('int_game_registry') }} g
      on g.game_nk = o.game_nk and not g.is_ambiguous_nk
),

per_round as (
    select
        game_id,
        round_number,
        any_value(season)                               as season,
        count(*)                                        as team_rows,
        count(*) filter (where won)                     as winner_rows,
        any_value(team_name) filter (where won)         as winner_team_name,
        any_value(team_name_key) filter (where won)     as winner_team_name_key,
        any_value(team_name) filter (where not won)     as loser_team_name,
        any_value(team_name_key) filter (where not won) as loser_team_name_key,
        any_value(method) filter (where won)            as win_method,
        any_value(method) filter (where not won)        as loss_method
    from outcomes
    group by game_id, round_number
)

select
    *,
    {{ round_end_reason('win_method') }} as round_end_reason,
    case {{ round_end_reason('win_method') }}
        when 'spike_detonated' then 'attack'
        when 'spike_defused' then 'defense'
        when 'time_expired' then 'defense'
    end as winner_side_evidence,
    -- A clean round has exactly one winner and one loser.
    (team_rows = 2 and winner_rows = 1) as is_well_formed
from per_round
