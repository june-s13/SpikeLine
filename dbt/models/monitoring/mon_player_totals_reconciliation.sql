-- External accuracy check: our per-player kill totals for a (tournament, stage, match type)
-- against vlr.gg's own aggregates (players_stats). Two independently produced numbers
-- that agree give much stronger assurance than any internal test.
with ours as (
    select
        m.season,
        lower(m.tournament_name)   as tournament_key,
        lower(m.stage_name)        as stage_key,
        lower(m.match_type)        as match_type_key,
        lower(p.player_name)       as player_name_key,
        sum(p.kills)               as kills,
        sum(p.deaths)              as deaths,
        count(*)                   as games
    from {{ ref('fct_player_games') }} p
    join {{ ref('int_match_registry') }} m using (match_id)
    group by all
),

theirs as (
    select
        season,
        lower(tournament_name)     as tournament_key,
        lower(stage_name)          as stage_key,
        lower(match_type)          as match_type_key,
        player_name_key,
        sum(kills)                 as kills,
        sum(deaths)                as deaths,
        count(*)                   as source_rows
    from {{ ref('stg_vct__player_tournament_stats') }}
    where is_player_total and not is_scope_rollup
    group by all
)

select
    t.season,
    t.tournament_key,
    t.stage_key,
    t.match_type_key,
    t.player_name_key,
    o.kills                                    as kills_ours,
    t.kills                                    as kills_vlr,
    o.deaths                                   as deaths_ours,
    t.deaths                                   as deaths_vlr,
    t.source_rows,
    o.kills is not null                        as is_found,
    coalesce(o.kills = t.kills and o.deaths = t.deaths, false) as is_match
from theirs t
left join ours o using (season, tournament_key, stage_key, match_type_key, player_name_key)
where t.source_rows = 1   -- a handle listed twice in one scope cannot be reconciled
