{% macro delete_fact_month() %}
    {% if is_incremental() %}
        {% set source_month = var('month', none) %}
        {% if source_month is none %}
            {{ exceptions.raise_compiler_error(
                "Incremental fact_trip builds require --vars '{month: YYYY-MM}'"
            ) }}
        {% endif %}
        delete from {{ this }} where source_month = '{{ source_month }}'
    {% else %}
        select 1
    {% endif %}
{% endmacro %}
