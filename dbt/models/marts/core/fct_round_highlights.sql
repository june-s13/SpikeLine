-- Grain: one row per (game, round, eliminator, eliminated player, highlight type).
-- Highlights are multi-kills ('2k'..'5k') and clutches ('1v1'..'1v5'). A clutch's kills
-- are listed under both types. To count clutches, count distinct
-- (game_id, round_number, eliminator) where highlight_category = 'clutch'.
select
    -- Exact handles, not lower-cased: two different players on one team can differ only
    -- by case (e.g. 'MateRy' and 'Matery' on JO Clan, 2021).
    {{ surrogate_key(['g.game_id', 'h.round_number', 'h.eliminator_team_name_key', 'h.eliminator_name',
                      'h.eliminated_team_name', 'h.eliminated_name', 'h.highlight_type']) }} as highlight_id,
    g.game_id,
    g.match_id,
    h.season,
    g.map_name,
    h.round_number,
    h.eliminator_team_name,
    tl.team_id                    as eliminator_team_id,
    h.eliminator_name,
    pl.player_id                  as eliminator_player_id,
    h.eliminator_agent,
    h.eliminated_team_name,
    h.eliminated_name,
    h.eliminated_agent,
    h.highlight_type,
    h.highlight_category,
    h.highlight_size
from {{ ref('stg_vct__round_highlights') }} h
join {{ ref('int_game_registry') }} g
  on g.game_nk = h.game_nk and not g.is_ambiguous_nk
left join {{ ref('int_player_lookup') }} pl
  on pl.season = h.season and pl.player_name_key = h.eliminator_name_key
left join {{ ref('int_team_lookup') }} tl
  on tl.season = h.season and tl.team_name_key = h.eliminator_team_name_key
