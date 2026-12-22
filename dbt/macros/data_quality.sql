{% macro test_no_duplicate_keys(model, column_name) %}
    select {{ column_name }}, count(*) as cnt
    from {{ model }}
    group by {{ column_name }}
    having count(*) > 1
{% endmacro %}

{% macro test_referential_integrity(model, column_name, ref_model, ref_column) %}
    select m.{{ column_name }}
    from {{ model }} m
    left join {{ ref_model }} r on m.{{ column_name }} = r.{{ ref_column }}
    where m.{{ column_name }} is not null
      and r.{{ ref_column }} is null
{% endmacro %}

{% macro test_freshness(model, timestamp_column, max_hours=24) %}
    select case
        when max({{ timestamp_column }}) < current_timestamp - interval '{{ max_hours }} hours'
        then 1 else 0
    end as is_stale
    from {{ model }}
{% endmacro %}

{% macro test_row_count_threshold(model, min_rows=1) %}
    select case
        when count(*) < {{ min_rows }} then 1 else 0
    end as below_threshold
    from {{ model }}
{% endmacro %}

{% macro test_numeric_distribution(model, column_name, stddev_threshold=0) %}
    select case
        when stddev({{ column_name }}) <= {{ stddev_threshold }} then 1 else 0
    end as low_variance
    from {{ model }}
    where {{ column_name }} is not null
{% endmacro %}