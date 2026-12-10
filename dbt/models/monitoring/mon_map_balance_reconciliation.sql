-- External accuracy check: our inferred attack round-win rate per tournament and map vs
-- the percentage the scraper itself publishes in maps_stats.csv. The source rounds to whole
-- percent, so agreement within 0.6 points counts as a match.
with ours as (
    select
        lower(t.tournament_name) as tournament_key,
        g.map_name,
        count(*) as games,
        sum(g.team_a_attack_rounds + g.team_b_attack_rounds) * 1.0
          / nullif(sum(g.team_a_attack_rounds + g.team_b_attack_rounds
                       + g.team_a_defense_rounds + g.team_b_defense_rounds), 0) as attack_rate_inferred,
        sum(g.team_a_attack_rounds_reported + g.team_b_attack_rounds_reported) * 1.0
          / nullif(sum(g.team_a_attack_rounds_reported + g.team_b_attack_rounds_reported
                       + g.team_a_defense_rounds_reported + g.team_b_defense_rounds_reported), 0)
                                                                            as attack_rate_reported_split
    from {{ ref('fct_games') }} g
    join {{ ref('dim_tournaments') }} t using (tournament_id)
    where g.team_a_attack_rounds is not null and g.team_b_attack_rounds is not null
    group by all
),

theirs as (
    select season, lower(tournament_name) as tournament_key, map_name, maps_played, attack_round_win_rate
    from {{ ref('stg_vct__map_side_stats') }}
    where is_tournament_total and map_name is not null and attack_round_win_rate is not null
    qualify count(*) over (partition by season, lower(tournament_name), map_name) = 1
)

select
    t.season,
    t.tournament_key,
    t.map_name,
    t.maps_played                                            as maps_played_source,
    o.games                                                  as games_ours,
    t.attack_round_win_rate                                  as attack_rate_source,
    o.attack_rate_inferred,
    o.attack_rate_reported_split,
    abs(o.attack_rate_inferred - t.attack_round_win_rate) <= 0.006       as is_match,
    abs(o.attack_rate_reported_split - t.attack_round_win_rate) <= 0.006 as reported_split_matches
from theirs t
join ours o using (tournament_key, map_name)
where t.maps_played >= 5
