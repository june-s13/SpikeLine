-- NULL rates of important measures, per model, column and season (long format).
{% set targets = {
    'fct_player_games': ['rating', 'average_combat_score', 'kills', 'deaths', 'assists', 'kast',
                         'average_damage_per_round', 'headshot_rate', 'first_kills', 'agent_name', 'won'],
    'fct_games': ['duration_seconds', 'team_a_attack_rounds', 'team_a_id', 'team_b_id', 'winner_team_name'],
    'fct_team_rounds': ['loadout_value', 'buy_type', 'round_end_reason', 'side', 'opponent_buy_type'],
    'fct_matches': ['team_a_id', 'team_b_id', 'winner_team_name', 'best_of_inferred'],
} %}

{% for model, columns in targets.items() %}
{% for column in columns %}
select
    '{{ model }}'                                             as model_name,
    '{{ column }}'                                            as column_name,
    season,
    count(*)                                                  as rows,
    count(*) filter (where {{ column }} is null)              as null_rows,
    count(*) filter (where {{ column }} is null) * 1.0 / count(*) as null_rate
from {{ ref(model) }}
group by season
{% if not loop.last %}union all{% endif %}
{% endfor %}
{% if not loop.last %}union all{% endif %}
{% endfor %}
