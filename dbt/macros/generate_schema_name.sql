{#
    Override dbt's default `generate_schema_name` macro.

    By default dbt concatenates the target (profile) schema with any custom
    `+schema:` set on a model or folder, e.g. target schema `silver` + custom
    schema `gold` -> `silver_gold`. That is why the models were landing in
    `silver_silver` / `silver_gold` instead of the intended `silver` / `gold`.

    The rest of the project (Airflow DAGs, the gold_quality_summary query, the
    README example queries, and the `silver_schema` / `gold_schema` vars in
    dbt_project.yml) all reference the bare `silver` and `gold` schemas, so we
    use the custom schema name verbatim and only fall back to the target schema
    when no custom schema is set.
#}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro -%}