{% macro card_reference(table) %}
    {% set mode = env_var('CARD_REFERENCE_SOURCE', 'snapshot') %}
    {% if mode == 'cdc' %}
        {{ source('card_cdc', table ~ '_cdc_current') }}
    {% elif mode == 'snapshot' %}
        {{ source('bronze', 'raw_' ~ table) }}
    {% else %}
        {{ exceptions.raise_compiler_error('CARD_REFERENCE_SOURCE must be snapshot or cdc') }}
    {% endif %}
{% endmacro %}
