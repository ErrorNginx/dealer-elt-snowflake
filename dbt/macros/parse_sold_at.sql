{#
  Parse the raw `sold_at` string of a dealer feed into a WIB TIMESTAMP_NTZ.
  1. try the feed's own format (var sold_at_formats, keyed by _source_name)
  2. fall back to the injected "mixed" format (var sold_at_fallback_format)
  Formats with an offset (TZH:TZM) are parsed as TIMESTAMP_TZ and converted
  to the business timezone, so every result is a wall-clock time in WIB.
#}
{% macro parse_sold_at(value_col, source_col) -%}
    {%- set tz = var('business_timezone') -%}
    {%- set formats = var('sold_at_formats') -%}
    {#- In dbt this var is always a mapping; a linter without dbt context gets a placeholder string. -#}
    {%- if formats is not mapping -%}{%- set formats = {'placeholder': 'YYYY-MM-DD'} -%}{%- endif -%}
    coalesce(
        case {{ source_col }}
        {%- for src, fmt in formats.items() %}
            when '{{ src }}' then
            {%- if 'TZH' in fmt %}
                convert_timezone('{{ tz }}', try_to_timestamp_tz({{ value_col }}, '{{ fmt }}'))::timestamp_ntz
            {%- else %}
                try_to_timestamp_ntz({{ value_col }}, '{{ fmt }}')
            {%- endif %}
        {%- endfor %}
        end,
        try_to_timestamp_ntz({{ value_col }}, '{{ var("sold_at_fallback_format") }}')
    )
{%- endmacro %}

{# UTC TIMESTAMP_TZ/LTZ -> WIB wall-clock TIMESTAMP_NTZ #}
{% macro to_wib(col) -%}
    convert_timezone('{{ var("business_timezone") }}', {{ col }})::timestamp_ntz
{%- endmacro %}
