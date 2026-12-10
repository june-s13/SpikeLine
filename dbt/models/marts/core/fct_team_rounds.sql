-- Grain: one row per team per round per game.
-- Joins economy (buy type, loadout) to round outcomes (how the round ended), the opponent's
-- buy in the same round, the running score, and the team's inferred side.
with eco as (
    select
        e.*,
        g.game_id,
        g.match_id,
        g.tournament_id
    from {{ ref('stg_vct__eco_rounds') }} e
    join {{ ref('int_game_registry') }} g
      on g.game_nk = e.game_nk and not g.is_ambiguous_nk
    -- conflicting (non-identical) duplicate rows for the same team and round are dropped
    qualify count(*) over (partition by g.game_id, e.round_number, e.team_name_key) = 1
),

eco_counted as (
    select *, count(*) over (partition by game_id, round_number) as teams_in_round
    from eco
),

paired as (
    select
        e.*,
        o.team_name      as opponent_team_name,
        o.buy_type       as opponent_buy_type,
        o.loadout_value  as opponent_loadout_value
    from eco_counted e
    left join eco_counted o
      on o.game_id = e.game_id
     and o.round_number = e.round_number
     and o.team_name_key <> e.team_name_key
     and e.teams_in_round = 2
)

select
    {{ surrogate_key(['p.game_id', 'p.round_number', 'p.team_name_key']) }} as team_round_id,
    p.game_id,
    p.match_id,
    p.tournament_id,
    p.season,
    p.map_name,
    p.round_number,
    case
        when p.round_number <= 12 then 'first_half'
        when p.round_number <= 24 then 'second_half'
        else 'overtime'
    end                                                    as round_phase,
    p.round_number in (1, 13)                              as is_pistol_round,
    p.team_name,
    tl.team_id,
    p.opponent_team_name,
    case
        when p.round_number > 24 or ss.starting_side is null then null
        when p.round_number <= 12 then ss.starting_side
        when ss.starting_side = 'attack' then 'defense'
        else 'attack'
    end                                                    as side,
    ss.side_vote_agreement                                 as side_confidence,
    p.buy_type,
    p.buy_type_source,
    p.buy_type_taxonomy,
    p.opponent_buy_type,
    p.loadout_value,
    p.opponent_loadout_value,
    p.remaining_credits,
    p.won,
    rr.round_end_reason,
    coalesce(sum(p.won::int) over w_before, 0)             as team_rounds_won_before,
    coalesce(sum((not p.won)::int) over w_before, 0)       as opponent_rounds_won_before
from paired p
left join {{ ref('int_round_results') }} rr
       on rr.game_id = p.game_id and rr.round_number = p.round_number
left join {{ ref('int_team_starting_sides') }} ss
       on ss.game_id = p.game_id and ss.team_name_key = p.team_name_key
left join {{ ref('int_team_lookup') }} tl
       on tl.season = p.season and tl.team_name_key = p.team_name_key
window w_before as (
    partition by p.game_id, p.team_name_key
    order by p.round_number
    rows between unbounded preceding and 1 preceding
)
