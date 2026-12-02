{#
    A custom generic test: it fails for every row outside [min_value, max_value].
    Nulls pass (comparisons with null are never true); use not_null when nulls are wrong.
#}
{% test is_between(model, column_name, min_value, max_value) %}
select *
from {{ model }}
where {{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }}
{% endtest %}
