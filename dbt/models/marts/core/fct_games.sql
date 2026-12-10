-- Grain: one row per game, i.e. one map played within a series (game_id).
-- Only maps that were actually played (have a round score) are included.
with registry as (
    select * from {{ ref('int_game_registry') }}
    where not is_ambiguous_nk
),

scores as (
    select *, count(*) over (partition by game_nk) as rows_for_nk
    from {{ ref('stg_vct__map_scores') }}
),

matches as (
    select match_id, match_nk from {{ ref('int_match_registry') }} where not is_ambiguous_nk
),

draft as (
    select m.match_id, d.team_name, d.team_name_key, d.action, lower(d.map_name) as map_key
    from {{ ref('stg_vct__draft_actions') }} d
    join matches m on m.match_nk = d.match_nk
),

picks as (
    select
        match_id,
        map_key,
        any_value(team_name)     as picked_by_team_name,
        any_value(team_name_key) as picked_by_team_name_key
    from draft
    where action = 'pick'
    group by match_id, map_key
),

drafted_matches as (
    select distinct match_id from draft
),

base as (
    select
        r.game_id,
        r.match_id,
        r.tournament_id,
        r.stage_id,
        s.season,
        r.map_name,
        s.team_a_name,
        s.team_a_name_key,
        s.team_b_name,
        s.team_b_name_key,
        s.team_a_rounds,
        s.team_b_rounds,
        s.team_a_attack_rounds  as team_a_attack_rounds_reported,
        s.team_a_defense_rounds as team_a_defense_rounds_reported,
        coalesce(s.team_a_overtime_rounds, 0) as team_a_overtime_rounds,
        s.team_b_attack_rounds  as team_b_attack_rounds_reported,
        s.team_b_defense_rounds as team_b_defense_rounds_reported,
        coalesce(s.team_b_overtime_rounds, 0) as team_b_overtime_rounds,
        s.duration_seconds,
        case
            when s.team_a_rounds > s.team_b_rounds then 'a'
            when s.team_b_rounds > s.team_a_rounds then 'b'
        end as winner_slot
    from registry r
    join scores s
      on s.game_nk = r.game_nk
     and s.rows_for_nk = 1
    -- 0-0 rows are forfeits or placeholders, not played maps.
    where not (coalesce(s.team_a_rounds, 0) = 0 and coalesce(s.team_b_rounds, 0) = 0)
)

select
    b.game_id,
    b.match_id,
    b.tournament_id,
    b.stage_id,
    b.season,
    b.map_name,
    b.team_a_name,
    ta.team_id                                                    as team_a_id,
    b.team_b_name,
    tb.team_id                                                    as team_b_id,
    b.team_a_rounds,
    b.team_b_rounds,
    -- Attack/defense splits come from round-level side inference (validated against
    -- player loadouts). The source's own split is kept as *_reported but is unreliable.
    sa.attack_rounds_won                                          as team_a_attack_rounds,
    sa.defense_rounds_won                                         as team_a_defense_rounds,
    b.team_a_overtime_rounds,
    sb.attack_rounds_won                                          as team_b_attack_rounds,
    sb.defense_rounds_won                                         as team_b_defense_rounds,
    b.team_b_overtime_rounds,
    b.team_a_attack_rounds_reported,
    b.team_a_defense_rounds_reported,
    b.team_b_attack_rounds_reported,
    b.team_b_defense_rounds_reported,
    b.team_a_rounds + b.team_b_rounds                             as total_rounds,
    abs(b.team_a_rounds - b.team_b_rounds)                        as round_margin,
    b.team_a_overtime_rounds + b.team_b_overtime_rounds > 0       as went_to_overtime,
    b.duration_seconds,
    case b.winner_slot when 'a' then b.team_a_name when 'b' then b.team_b_name end as winner_team_name,
    case b.winner_slot when 'a' then ta.team_id when 'b' then tb.team_id end      as winner_team_id,
    case
        when p.picked_by_team_name is not null then 'team_pick'
        when dm.match_id is not null then 'decider'
        else 'unknown'
    end                                                           as pick_type,
    p.picked_by_team_name,
    case
        when p.picked_by_team_name_key is null or b.winner_slot is null then null
        else p.picked_by_team_name_key = case b.winner_slot when 'a' then b.team_a_name_key
                                                            else b.team_b_name_key end
    end                                                           as picked_by_team_won
from base b
left join picks p on p.match_id = b.match_id and p.map_key = lower(b.map_name)
left join drafted_matches dm on dm.match_id = b.match_id
left join {{ ref('int_team_game_side_wins') }} sa on sa.game_id = b.game_id and sa.team_name_key = b.team_a_name_key
left join {{ ref('int_team_game_side_wins') }} sb on sb.game_id = b.game_id and sb.team_name_key = b.team_b_name_key
left join {{ ref('int_team_lookup') }} ta on ta.season = b.season and ta.team_name_key = b.team_a_name_key
left join {{ ref('int_team_lookup') }} tb on tb.season = b.season and tb.team_name_key = b.team_b_name_key
