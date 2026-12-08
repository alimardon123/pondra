{#- Pondra keeps a materialized view current as rows are written: there is nothing to refresh. The empty
    statement is what the materialization skips, and the log says so for each model that asks. -#}

{% macro pondra__refresh_materialized_view(relation) -%}
  {%- do log("dbt-pondra: " ~ relation ~ " is kept current by Pondra as rows are written, so it is not refreshed", info=True) -%}
{%- endmacro %}


{% macro pondra__get_replace_materialized_view_sql(relation, sql) %}
  create or replace materialized view {{ relation }} as
    {{ sql }};
{% endmacro %}
