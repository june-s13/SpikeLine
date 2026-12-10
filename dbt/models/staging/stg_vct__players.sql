-- Player handle to vlr.gg player ID, per season. Handles are not unique (in 2021, 259
-- handles map to more than one ID) and some IDs are missing; see int_player_lookup.
with source as (
    select * from {{ source('bronze', 'players_ids') }}
)

select
    {{ parse_bigint('player_id') }}  as player_id,
    {{ clean_text('player') }}       as player_name,
    {{ name_key('player') }}         as player_name_key,
    _season                          as season,
    _source_file,
    _source_row_number
from source
where {{ clean_text('player') }} is not null
{{ dedupe_exact(['player', 'player_id']) }}
