-- Agents from the reference seed, plus any agent seen in the data but missing from the
-- seed (role 'unknown'). The role test on this model warns when a new agent appears.
with seed as (
    select * from {{ ref('agent_roles') }}
),

observed as (
    select unnest(agents) as agent_name from {{ ref('stg_vct__player_map_stats') }} where not is_series_rollup
    union
    select eliminator_agent from {{ ref('stg_vct__round_highlights') }}
    union
    select unnest(agents) from {{ ref('stg_vct__team_compositions') }}
),

all_agents as (
    select agent_name from observed where agent_name is not null
    union
    select agent_name from seed
)

select
    a.agent_name,
    coalesce(s.display_name, upper(a.agent_name[1]) || a.agent_name[2:]) as display_name,
    coalesce(s.role, 'unknown')                                          as role,
    s.release_year,
    s.agent_name is not null                                             as is_in_reference_seed
from all_agents a
left join seed s using (agent_name)
