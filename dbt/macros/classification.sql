{# ------------------------------------------------------------------------------
   Business classification rules, kept in one place so marts and tests agree.
------------------------------------------------------------------------------- #}

{# Event tier, from tournament naming conventions (VCT restructured in 2023). #}
{% macro event_tier(name, season) -%}
    case
        when {{ name }} ilike 'valorant champions 20%' then 'Champions'
        when {{ name }} ilike '%masters%' or {{ name }} ilike '%lock-in%' then 'Masters'
        when {{ name }} ilike '%last chance qualifier%' or {{ name }} ilike '%china qualifier%' then 'Qualifier'
        when {{ season }} >= 2023 and (
                {{ name }} ilike '%league%' or {{ name }} ilike '%kickoff%' or {{ name }} ilike '%stage _%'
             ) then 'VCT League'
        when {{ name }} ilike '%challengers%' or {{ name }} ilike '%promotion%'
          or {{ name }} ilike 'oceania tour%' or {{ name }} ilike 'road to vct%'
          or ({{ season }} <= 2022 and {{ name }} ilike 'champions tour%') then 'Challengers'
        else 'Third-party'
    end
{%- endmacro %}

{# Region, from tournament naming conventions. International events are 'International'. #}
{% macro event_region(name) -%}
    case
        when {{ name }} ilike 'valorant champions 20%' or {{ name }} ilike '%masters%'
          or {{ name }} ilike '%lock-in%' then 'International'
        when {{ name }} ilike '%americas%' then 'Americas'
        when {{ name }} ilike '%emea%' then 'EMEA'
        when {{ name }} ilike '%pacific%' then 'Pacific'
        when {{ name }} ilike '%china%' then 'China'
        when {{ name }} ilike '%north america%' then 'North America'
        when {{ name }} ilike '%brazil%' or {{ name }} ilike '%latam/br%' then 'Brazil'
        when {{ name }} ilike '%latin america%' or {{ name }} ilike '%south america%' then 'Latin America'
        when {{ name }} ilike '%europe%' or {{ name }} ilike '%turkey%' or {{ name }} ilike '%cis%' then 'Europe'
        when {{ name }} ilike '%korea%' or {{ name }} ilike '%japan%' or {{ name }} ilike '%east asia%'
          or {{ name }} ilike '%hong kong%' then 'East Asia'
        when {{ name }} ilike '%asia-pacific%' or {{ name }} ilike '%southeast asia%' or {{ name }} ilike '%sea %'
          or {{ name }} ilike '%indonesia%' or {{ name }} ilike '%philippines%' or {{ name }} ilike '%thailand%'
          or {{ name }} ilike '%vietnam%' or {{ name }} ilike '%malaysia%' or {{ name }} ilike '%oceania%'
          or {{ name }} ilike '%india%' or {{ name }} ilike '%south asia%' then 'Asia-Pacific'
        else 'Other'
    end
{%- endmacro %}

{# ------------------------------------------------------------------------------
   Conformed buy type. The source changed taxonomy in 2023:
     legacy (<=2022): 'Eco: 0-5k', 'Semi-eco: 5-10k', 'Semi-buy: 10-20k', 'Full buy: 20k+'
     modern (2023+) : 'Pistol', 'Eco' (<10k), 'Half Buy' (10-18k), 'Full Buy' (18k+)
   Conformed classes: pistol | eco | half_buy | full_buy.
   Known limitation: legacy half/full splits at 20k, modern at 18k (see docs/data_quality.md).
   Legacy pistol rounds are labelled 'Eco: 0-5k' in the source, so they are identified
   by round number (1 and 13 are the first rounds of each regulation half).
------------------------------------------------------------------------------- #}
{% macro conformed_buy_type(source_label, round_number) -%}
    case
        when lower(trim({{ source_label }})) = 'pistol' then 'pistol'
        when {{ round_number }} in (1, 13) and lower(trim({{ source_label }})) like 'eco%' then 'pistol'
        when lower(trim({{ source_label }})) like 'eco%' or lower(trim({{ source_label }})) like 'semi-eco%' then 'eco'
        when lower(trim({{ source_label }})) like 'semi-buy%' or lower(trim({{ source_label }})) = 'half buy' then 'half_buy'
        when lower(trim({{ source_label }})) like 'full buy%' then 'full_buy'
    end
{%- endmacro %}

{# Canonical round-end reason from the winner-side method label. #}
{% macro round_end_reason(win_method) -%}
    case lower(trim({{ win_method }}))
        when 'elimination' then 'elimination'
        when 'detonated' then 'spike_detonated'
        when 'defused' then 'spike_defused'
        when 'time expiry (no plant)' then 'time_expired'
    end
{%- endmacro %}
