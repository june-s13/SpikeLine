-- Grain: one row per series (match_id).
with registry as (
    select * from {{ ref('int_match_registry') }}
    where not is_ambiguous_nk
),

scores as (
    select *, count(*) over (partition by match_nk) as rows_for_nk
    from {{ ref('stg_vct__match_scores') }}
),

joined as (
    select
        r.match_id,
        r.tournament_id,
        r.stage_id,
        s.season,
        r.tournament_name,
        r.stage_name,
        r.match_type,
        r.match_name,
        s.team_a_name,
        s.team_a_name_key,
        s.team_b_name,
        s.team_b_name_key,
        s.team_a_maps_won as team_a_series_score_raw,
        s.team_b_maps_won as team_b_series_score_raw,
        -- Some Bo1 series (mostly 2021 qualifiers) report the round score (e.g. 13-7) in
        -- place of maps won. A score above 3 cannot be a map count, so it is normalised to 1-0.
        case when greatest(s.team_a_maps_won, s.team_b_maps_won) > 3 then 'rounds' else 'maps' end
            as series_score_unit,
        case when greatest(s.team_a_maps_won, s.team_b_maps_won) > 3
             then (s.team_a_maps_won > s.team_b_maps_won)::int else s.team_a_maps_won end as team_a_maps_won,
        case when greatest(s.team_a_maps_won, s.team_b_maps_won) > 3
             then (s.team_b_maps_won > s.team_a_maps_won)::int else s.team_b_maps_won end as team_b_maps_won,
        s.reported_winner_name,
        case
            when s.team_a_maps_won > s.team_b_maps_won then 'a'
            when s.team_b_maps_won > s.team_a_maps_won then 'b'
        end as winner_slot
    from registry r
    join scores s
      on s.match_nk = r.match_nk
     and s.rows_for_nk = 1
)

select
    j.match_id,
    j.tournament_id,
    j.stage_id,
    j.season,
    j.tournament_name,
    j.stage_name,
    j.match_type,
    j.match_name,
    j.team_a_name,
    ta.team_id                                               as team_a_id,
    j.team_b_name,
    tb.team_id                                               as team_b_id,
    j.team_a_maps_won,
    j.team_b_maps_won,
    j.team_a_maps_won + j.team_b_maps_won                    as maps_played,
    j.series_score_unit,
    j.team_a_series_score_raw,
    j.team_b_series_score_raw,
    case
        -- 1-1 is a legitimate best-of-2 result (2021 Challengers group stages)
        when j.team_a_maps_won = 1 and j.team_b_maps_won = 1 then 2
        when greatest(j.team_a_maps_won, j.team_b_maps_won) between 1 and 3
            then greatest(j.team_a_maps_won, j.team_b_maps_won) * 2 - 1
    end                                                      as best_of_inferred,
    case j.winner_slot when 'a' then j.team_a_name when 'b' then j.team_b_name end as winner_team_name,
    case j.winner_slot when 'a' then ta.team_id when 'b' then tb.team_id end      as winner_team_id,
    j.reported_winner_name,
    -- Both team columns must name a team that appears in the series' own match name
    -- ('NRG vs T1'). This catches an entity labelled as a different team, as NRG was.
    strpos(lower(j.match_name), lower(j.team_a_name)) > 0
        and strpos(lower(j.match_name), lower(j.team_b_name)) > 0
                                                             as is_team_label_consistent,
    -- The source states the winner twice (score and 'X won' text); they must agree.
    j.reported_winner_name is null
        or lower(j.reported_winner_name) = lower(
            case j.winner_slot when 'a' then j.team_a_name when 'b' then j.team_b_name end
        )                                                    as is_winner_consistent
from joined j
left join {{ ref('int_team_lookup') }} ta on ta.season = j.season and ta.team_name_key = j.team_a_name_key
left join {{ ref('int_team_lookup') }} tb on tb.season = j.season and tb.team_name_key = j.team_b_name_key
