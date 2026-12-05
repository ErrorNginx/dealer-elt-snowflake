{#
  on-run-end hook: append the result of every data test in this invocation to
  META.DQ_RESULTS (replaces Data Metric Functions, which need Enterprise).
#}
{% macro store_test_results(results) %}
    {%- if execute -%}
    {%- set tests = [] -%}
    {%- for r in results if r.node.resource_type == 'test' -%}
        {%- do tests.append(r) -%}
    {%- endfor -%}
    {%- if tests | length > 0 -%}
    {%- set table = target.database ~ '.META.DQ_RESULTS' -%}
    create table if not exists {{ table }} (
        invocation_id  varchar,
        run_at         timestamp_tz,
        target_name    varchar,
        test_name      varchar,
        test_unique_id varchar,
        tested_model   varchar,
        status         varchar,
        failures       number,
        message        varchar
    );
    insert into {{ table }}
        (invocation_id, run_at, target_name, test_name, test_unique_id, tested_model, status, failures, message)
    values
    {%- for r in tests %}
        ('{{ invocation_id }}', current_timestamp(), '{{ target.name }}',
         '{{ r.node.name }}', '{{ r.node.unique_id }}',
         '{{ (r.node.depends_on.nodes | first or "") | replace("'", "") }}',
         '{{ r.status }}', {{ r.failures if r.failures is not none else 'null' }},
         '{{ (r.message or "") | replace("\\", "") | replace("'", "") | truncate(500) }}')
        {{- "," if not loop.last }}
    {%- endfor %};
    {%- endif -%}
    {%- endif -%}
{% endmacro %}
