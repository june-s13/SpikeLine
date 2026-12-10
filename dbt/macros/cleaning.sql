{# ------------------------------------------------------------------------------
   Cleaning macros shared by the staging models. Bronze stores every value as text
   exactly as scraped; these turn it into typed, comparable values. Each macro returns
   NULL (never an error) on unparseable input, so a bad value shows up as a completeness
   issue in data quality monitoring instead of crashing the build.
------------------------------------------------------------------------------- #}

{# Trim, collapse inner whitespace, and turn empty strings into NULL. #}
{% macro clean_text(col) -%}
    nullif(trim(regexp_replace({{ col }}, '\s+', ' ', 'g')), '')
{%- endmacro %}

{# Team name with reviewed corrections applied (var team_name_corrections in dbt_project.yml).
   Needs the bronze _season column in scope. #}
{% macro team_name(col) -%}
    {%- set corrections = var('team_name_corrections', []) -%}
    {%- if corrections | length == 0 -%}
        {{ clean_text(col) }}
    {%- else -%}
    case
        {%- for c in corrections %}
        when {{ clean_text(col) }} = '{{ c.source_name | replace("'", "''") }}'
             and _season between {{ c.min_season }} and {{ c.max_season }}
            then '{{ c.corrected_name | replace("'", "''") }}'
        {%- endfor %}
        else {{ clean_text(col) }}
    end
    {%- endif -%}
{%- endmacro %}

{% macro team_name_key(col) -%}
    lower({{ team_name(col) }})
{%- endmacro %}

{# Join-key form of a name: cleaned and lower-cased. #}
{% macro name_key(col) -%}
    lower({{ clean_text(col) }})
{%- endmacro %}

{# '63%' -> 0.63 ; '' -> NULL #}
{% macro parse_pct(col) -%}
    (try_cast(nullif(trim(replace({{ col }}, '%', '')), '') as double) / 100.0)
{%- endmacro %}

{# '13', '13.0', ' 13 ' -> 13 #}
{% macro parse_int(col) -%}
    try_cast(try_cast(nullif(trim({{ col }}), '') as double) as integer)
{%- endmacro %}

{% macro parse_double(col) -%}
    try_cast(nullif(trim({{ col }}), '') as double)
{%- endmacro %}

{% macro parse_bigint(col) -%}
    try_cast(try_cast(nullif(trim({{ col }}), '') as double) as bigint)
{%- endmacro %}

{# 'MM:SS' or 'H:MM:SS' -> seconds #}
{% macro parse_duration_seconds(col) -%}
    case
        when {{ col }} is null then null
        when len(string_split(trim({{ col }}), ':')) = 3 then
            try_cast(string_split(trim({{ col }}), ':')[1] as integer) * 3600
          + try_cast(string_split(trim({{ col }}), ':')[2] as integer) * 60
          + try_cast(string_split(trim({{ col }}), ':')[3] as integer)
        when len(string_split(trim({{ col }}), ':')) = 2 then
            try_cast(string_split(trim({{ col }}), ':')[1] as integer) * 60
          + try_cast(string_split(trim({{ col }}), ':')[2] as integer)
    end
{%- endmacro %}

{# '1 / 3' -> first or second number #}
{% macro parse_fraction_part(col, part) -%}
    try_cast(trim(string_split({{ col }}, '/')[{{ part }}]) as integer)
{%- endmacro %}

{# Agent names: lower-case and no separators ('KAY/O' -> 'kayo'). #}
{% macro clean_agent(col) -%}
    nullif(regexp_replace(lower(trim({{ col }})), '[^a-z0-9]', '', 'g'), '')
{%- endmacro %}

{# Map names: 'TBD' and blanks are not maps. #}
{% macro clean_map(col) -%}
    case when upper(trim({{ col }})) in ('', 'TBD') then null else {{ clean_text(col) }} end
{%- endmacro %}

{# Deterministic surrogate key from one or more columns (NULL-safe). #}
{% macro surrogate_key(cols) -%}
    md5(concat_ws('||'
    {%- for c in cols -%}
        , coalesce(cast({{ c }} as varchar), '_null_')
    {%- endfor -%}
    ))
{%- endmacro %}

{# Natural key of a series: (tournament, stage, match type, match name), compared case-insensitively. #}
{% macro match_nk(tournament='tournament', stage='stage', match_type='match_type', match_name='match_name') -%}
    {{ surrogate_key([name_key(tournament), name_key(stage), name_key(match_type), name_key(match_name)]) }}
{%- endmacro %}

{# Natural key of a game (one map in a series). #}
{% macro game_nk(tournament='tournament', stage='stage', match_type='match_type', match_name='match_name', map='map') -%}
    {{ surrogate_key([name_key(tournament), name_key(stage), name_key(match_type), name_key(match_name), name_key(map)]) }}
{%- endmacro %}

{# Keep one copy of exact duplicate rows (identical business columns) within one source
   file, first in source order. Scoped to _source_file on purpose: the same player or team
   legitimately appears in every season's file, and those rows are not duplicates. #}
{% macro dedupe_exact(business_cols) -%}
    qualify row_number() over (
        partition by _source_file, {{ business_cols | join(', ') }}
        order by _source_row_number
    ) = 1
{%- endmacro %}
