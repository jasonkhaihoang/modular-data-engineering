{%- macro lake_root() -%}
  {%- set root = env_var('LAKE_ROOT', 'data/lake') -%}
  {%- if root.endswith('/') -%}{{ root[:-1] }}{%- else -%}{{ root }}{%- endif -%}
{%- endmacro -%}

{%- macro lake_path(layer, entity) -%}
  {{ lake_root() }}/{{ var('domain', 'shipping') }}/{{ layer }}/{{ entity }}
{%- endmacro -%}

{%- macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro -%}

{%- macro locode_list() -%}
  ({% for locode in var('locodes') %}'{{ locode }}'{% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro -%}

{#- Name of the temp view created by the materialization for a change window. -#}
{%- macro cdf_changes(upstream) -%}
  {{ model.name }}__cdf__{{ upstream.split('.')[-1] }}
{%- endmacro -%}
