-- Validity: from 2023 loadout values exist, so pistol rounds (1 and 13) must not be
-- full buys. A violation means round numbering or the buy-type mapping is off.
{{ config(severity='warn', meta={'dq_dimension': 'validity'}) }}

select team_round_id, season, round_number, buy_type, loadout_value
from {{ ref('fct_team_rounds') }}
where is_pistol_round
  and season >= 2023
  and buy_type = 'full_buy'
