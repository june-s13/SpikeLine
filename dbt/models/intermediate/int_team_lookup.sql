-- Resolves (season, team name) to a vlr.gg team_id: within the season first, then across
-- seasons if the name is globally unambiguous (a few teams appear in a season's results
-- but only in another season's ID file).
with ids as (
    select distinct season, team_name_key, team_id
    from {{ ref('stg_vct__teams') }}
    where team_id is not null
),

season_level as (
    select season, team_name_key, min(team_id) as team_id, count(distinct team_id) as n_ids
    from ids group by season, team_name_key
),

global_level as (
    select team_name_key, min(team_id) as team_id, count(distinct team_id) as n_ids
    from ids group by team_name_key
),

-- every (season, name) we might need to resolve
needed as (
    select distinct season, team_a_name_key as team_name_key from {{ ref('stg_vct__match_scores') }}
    union
    select distinct season, team_b_name_key from {{ ref('stg_vct__match_scores') }}
    union
    select distinct season, team_name_key from season_level
)

select
    n.season,
    n.team_name_key,
    coalesce(
        case when s.n_ids = 1 then s.team_id end,
        case when s.team_id is null and g.n_ids = 1 then g.team_id end
    ) as team_id,
    case
        when s.n_ids = 1 then 'resolved'
        when s.team_id is null and g.n_ids = 1 then 'resolved_other_season'
        when coalesce(s.n_ids, g.n_ids, 0) > 1 then 'ambiguous'
        else 'unknown'
    end as resolution_status
from needed n
left join season_level s on s.season = n.season and s.team_name_key = n.team_name_key
left join global_level g on g.team_name_key = n.team_name_key
