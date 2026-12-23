{%- macro currency_list() -%}
  {{ value_list(var('currencies')) }}
{%- endmacro -%}

{%- macro credit_rating_list() -%}
  {{ value_list(var('credit_ratings')) }}
{%- endmacro -%}

{%- macro doc_type_list() -%}
  {{ value_list(var('doc_types')) }}
{%- endmacro -%}

{%- macro discrepancy_code_list() -%}
  {{ value_list(var('discrepancy_codes')) }}
{%- endmacro -%}

{%- macro discrepancy_reason_list() -%}
  {{ value_list(var('discrepancy_reasons')) }}
{%- endmacro -%}

{%- macro general_discrepancy_reason_list() -%}
  {{ value_list(var('discrepancy_reasons_general')) }}
{%- endmacro -%}
