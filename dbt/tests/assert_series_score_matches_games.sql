-- Cross-fact consistency: when every map of a series is present, the maps each team won in
-- fct_games must equal the series score in fct_matches.
{{ config(severity='warn', meta={'dq_dimension': 'consistency'}) }}

with games as (
    select
        g.match_id,
        count(*) as games_found,
        count(*) filter (where lower(g.winner_team_name) = lower(m.team_a_name)) as team_a_games_won,
        count(*) filter (where lower(g.winner_team_name) = lower(m.team_b_name)) as team_b_games_won
    from {{ ref('fct_games') }} g
    join {{ ref('fct_matches') }} m using (match_id)
    group by g.match_id
)

select
    m.match_id,
    m.season,
    m.match_name,
    m.team_a_maps_won,
    g.team_a_games_won,
    m.team_b_maps_won,
    g.team_b_games_won
from {{ ref('fct_matches') }} m
join games g using (match_id)
where g.games_found = m.maps_played
  and (g.team_a_games_won <> m.team_a_maps_won or g.team_b_games_won <> m.team_b_maps_won)
