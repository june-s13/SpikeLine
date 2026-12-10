-- Rows touched by the reviewed team-name corrections (var team_name_corrections), so the
-- size of every manual correction stays visible.
{% set corrections = var('team_name_corrections', []) %}
{% if corrections | length == 0 %}
select null::varchar as source_name, null::varchar as corrected_name, null::varchar as source_table,
       null::smallint as season, 0::bigint as rows_corrected
where false
{% else %}
{% for c in corrections %}
select '{{ c.source_name }}' as source_name, '{{ c.corrected_name }}' as corrected_name,
       'scores' as source_table, _season as season, count(*) as rows_corrected
from {{ source('bronze', 'scores') }}
where (trim(team_a) = '{{ c.source_name }}' or trim(team_b) = '{{ c.source_name }}')
  and _season between {{ c.min_season }} and {{ c.max_season }}
group by _season
union all
select '{{ c.source_name }}', '{{ c.corrected_name }}', 'overview', _season, count(*)
from {{ source('bronze', 'overview') }}
where trim(team) = '{{ c.source_name }}'
  and _season between {{ c.min_season }} and {{ c.max_season }}
group by _season
{% if not loop.last %}union all{% endif %}
{% endfor %}
{% endif %}
