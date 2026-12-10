-- Player season stats. Only rows with a resolved player_id are included, because
-- aggregating by handle would merge different people who share one (common in 2021-22).
-- Rate stats are round-weighted, not averaged per game.
with games as (
    select *
    from {{ ref('fct_player_games') }}
    where player_id is not null
),

clutches as (
    select season, eliminator_player_id as player_id,
           count(distinct (game_id, round_number)) as clutches_won
    from {{ ref('fct_round_highlights') }}
    where highlight_category = 'clutch' and eliminator_player_id is not null
    group by all
),

aces as (
    select season, eliminator_player_id as player_id,
           count(distinct (game_id, round_number)) as aces
    from {{ ref('fct_round_highlights') }}
    where highlight_type = '5k' and eliminator_player_id is not null
    group by all
),

agg as (
    select
        season,
        player_id,
        mode(team_name)                                  as primary_team_name,
        count(distinct team_name)                        as teams_played_for,
        count(*)                                         as games,
        sum(rounds_played)                               as rounds,
        avg(won::int)                                    as game_win_rate,
        sum(kills)                                       as kills,
        sum(deaths)                                      as deaths,
        sum(assists)                                     as assists,
        sum(first_kills)                                 as first_kills,
        sum(first_deaths)                                as first_deaths,
        sum(rating * rounds_played) filter (where rating is not null)
            / nullif(sum(rounds_played) filter (where rating is not null), 0)               as rating,
        sum(average_combat_score * rounds_played) filter (where average_combat_score is not null)
            / nullif(sum(rounds_played) filter (where average_combat_score is not null), 0) as average_combat_score,
        sum(average_damage_per_round * rounds_played) filter (where average_damage_per_round is not null)
            / nullif(sum(rounds_played) filter (where average_damage_per_round is not null), 0) as average_damage_per_round,
        sum(kast * rounds_played) filter (where kast is not null)
            / nullif(sum(rounds_played) filter (where kast is not null), 0)                 as kast,
        avg(headshot_rate)                               as headshot_rate,
        mode(agent_name)                                 as most_played_agent,
        count(distinct agent_name)                       as agent_pool_size
    from games
    group by season, player_id
)

select
    a.season,
    a.player_id,
    p.player_name,
    a.primary_team_name,
    a.teams_played_for,
    a.games,
    a.rounds,
    a.game_win_rate,
    a.kills,
    a.deaths,
    a.assists,
    a.kills * 1.0 / nullif(a.deaths, 0)              as kd_ratio,
    a.kills * 1.0 / nullif(a.rounds, 0)              as kills_per_round,
    a.first_kills * 1.0 / nullif(a.rounds, 0)        as first_kills_per_round,
    a.first_deaths * 1.0 / nullif(a.rounds, 0)       as first_deaths_per_round,
    a.rating,
    a.average_combat_score,
    a.average_damage_per_round,
    a.kast,
    a.headshot_rate,
    coalesce(c.clutches_won, 0)                      as clutches_won,
    coalesce(x.aces, 0)                              as aces,
    a.most_played_agent,
    a.agent_pool_size,
    rank() over (partition by a.season order by a.rating desc nulls last) as rating_rank
from agg a
left join {{ ref('dim_players') }} p using (player_id)
left join clutches c using (season, player_id)
left join aces x using (season, player_id)
where a.games >= {{ var('leaderboard_min_games') }}
