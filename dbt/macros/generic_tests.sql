{# ------------------------------------------------------------------------------
   Project generic tests. Written in-house instead of depending on dbt_utils so the
   project builds offline (CI and restricted networks) with no `dbt deps` step.
   Every test returns the failing rows; with store_failures they land in the dq_audit
   schema for triage.
------------------------------------------------------------------------------- #}

{# Rows where a SQL boolean expression is false. #}
{% test expression_is_true(model, expression, where=none) %}
select *
from {{ model }}
where not coalesce(({{ expression }}), false)
{% if where %} and ({{ where }}) {% endif %}
{% endtest %}


{# Combinations of columns that are not unique. #}
{% test unique_combination(model, combination) %}
select {{ combination | join(', ') }}, count(*) as n_rows
from {{ model }}
group by {{ combination | join(', ') }}
having count(*) > 1
{% endtest %}


{# Values outside [min_value, max_value]. NULLs are ignored; completeness is tested separately. #}
{% test accepted_range(model, column_name, min_value=none, max_value=none, where=none) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and (
      false
      {% if min_value is not none %} or {{ column_name }} < {{ min_value }} {% endif %}
      {% if max_value is not none %} or {{ column_name }} > {{ max_value }} {% endif %}
  )
{% if where %} and ({{ where }}) {% endif %}
{% endtest %}


{# Completeness: fail when the NULL fraction of a column exceeds a threshold.
   `group_by` evaluates the threshold separately per group (e.g. per season). #}
{% test max_null_fraction(model, column_name, max_fraction, group_by=none, where=none) %}
select
    {% if group_by %}{{ group_by }} as grp,{% endif %}
    count(*) as n_rows,
    count(*) filter (where {{ column_name }} is null) as n_null,
    count(*) filter (where {{ column_name }} is null) * 1.0 / nullif(count(*), 0) as null_fraction
from {{ model }}
{% if where %} where {{ where }} {% endif %}
{% if group_by %} group by {{ group_by }} {% endif %}
having count(*) filter (where {{ column_name }} is null) * 1.0 / nullif(count(*), 0) > {{ max_fraction }}
{% endtest %}


{# Volume: the model must have at least `min_rows` rows. #}
{% test min_row_count(model, min_rows) %}
select count(*) as n_rows
from {{ model }}
having count(*) < {{ min_rows }}
{% endtest %}


{# Coverage: fail when fewer than `min_fraction` of rows satisfy a condition (per group). #}
{% test min_fraction_true(model, expression, min_fraction, group_by=none, where=none) %}
select
    {% if group_by %}{{ group_by }} as grp,{% endif %}
    count(*) as n_rows,
    avg(case when ({{ expression }}) then 1.0 else 0.0 end) as fraction_true
from {{ model }}
{% if where %} where {{ where }} {% endif %}
{% if group_by %} group by {{ group_by }} {% endif %}
having avg(case when ({{ expression }}) then 1.0 else 0.0 end) < {{ min_fraction }}
{% endtest %}
