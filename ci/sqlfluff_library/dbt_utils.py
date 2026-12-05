"""Lint-only stand-ins for dbt_utils macros.

sqlfluff's jinja templater has no dbt packages, so `dbt_utils.<macro>` would be
undefined. Modules in this folder become jinja globals (sqlfluff `library_path`).
They only need to render valid SQL of the same shape; dbt never uses them.
"""


def generate_surrogate_key(field_list):
    return "md5(concat(" + ", ".join(str(f) for f in field_list) + "))"


def date_spine(datepart, start_date, end_date):
    return f"select dateadd({datepart}, seq4(), {start_date}) as date_day from table(generator(rowcount => 10))"
