-- One row per vlr.gg team ID, labelled with the team's most recent name.
with ids as (
    select team_id, team_name, team_name_key, season
    from {{ ref('stg_vct__teams') }}
    where team_id is not null
),

teams as (
    select
        team_id,
        arg_max(team_name, season)        as team_name,
        min(season)                       as first_season,
        max(season)                       as last_season,
        count(distinct team_name_key)     as name_variants
    from ids
    group by team_id
),

abbreviations as (
    select team_name_key, arg_max(team_abbreviation, season) as team_abbreviation
    from {{ ref('stg_vct__team_abbreviations') }}
    group by team_name_key
)

select
    t.team_id,
    t.team_name,
    a.team_abbreviation,
    t.first_season,
    t.last_season,
    t.name_variants
from teams t
left join abbreviations a on a.team_name_key = lower(t.team_name)
