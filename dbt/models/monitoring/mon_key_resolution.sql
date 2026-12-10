-- How much of the source survives entity resolution, per season. Falling rates mean
-- facts are silently losing rows (a broken join key, a renamed entity, new drift).
with checks as (
    select season, 'games_with_scores_resolved' as check_name,
           (select count(*) from {{ ref('fct_games') }} g where g.season = s.season) as numerator,
           count(*) as denominator
    from {{ ref('stg_vct__map_scores') }} s
    group by season

    union all
    select season, 'matches_resolved',
           (select count(*) from {{ ref('fct_matches') }} m where m.season = s.season),
           count(*)
    from {{ ref('stg_vct__match_scores') }} s
    group by season

    union all
    select season, 'player_rows_with_player_id',
           count(*) filter (where player_id is not null), count(*)
    from {{ ref('fct_player_games') }}
    group by season

    union all
    select season, 'player_rows_with_team_id',
           count(*) filter (where team_id is not null), count(*)
    from {{ ref('fct_player_games') }}
    group by season

    union all
    select season, 'games_with_both_team_ids',
           count(*) filter (where team_a_id is not null and team_b_id is not null), count(*)
    from {{ ref('fct_games') }}
    group by season

    union all
    select season, 'team_rounds_with_opponent',
           count(*) filter (where opponent_buy_type is not null), count(*)
    from {{ ref('fct_team_rounds') }}
    group by season

    union all
    select season, 'team_rounds_with_inferred_side',
           count(*) filter (where side is not null), count(*) filter (where round_phase <> 'overtime')
    from {{ ref('fct_team_rounds') }}
    group by season
)

select
    season,
    check_name,
    numerator,
    denominator,
    numerator * 1.0 / nullif(denominator, 0) as rate
from checks
