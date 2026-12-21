{% test valid_locode(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} is null or {{ column_name }} not in {{ locode_list() }}
{% endtest %}
