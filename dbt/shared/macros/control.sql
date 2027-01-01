{%- macro control_relation() -%}
  control.{{ var('control_table', 'dbt_model_versions') }}
{%- endmacro -%}

{%- macro relation_exists(relation) -%}
  {%- set parts = relation.split('.') -%}
  {%- set schema_name = parts[-2] -%}
  {%- set identifier = parts[-1] -%}
  {%- set res = run_query("SHOW TABLES IN " ~ schema_name ~ " LIKE '" ~ identifier ~ "'") -%}
  {{ return((res.rows | length) > 0) }}
{%- endmacro -%}

{%- macro refresh_external_delta(schema_name, identifier, path, properties=none) -%}
  {%- if (env_var('DBT_RESET_CATALOG', 'false') | lower) == 'true' -%}
    {#- Temp lakes share one catalog: rebind entries that may point at another lake. -#}
    {%- do run_query("DROP TABLE IF EXISTS " ~ schema_name ~ "." ~ identifier) -%}
    {%- do run_query(
        "CREATE TABLE " ~ schema_name ~ "." ~ identifier
        ~ " USING DELTA LOCATION '" ~ path ~ "' " ~ properties_clause(properties)
    ) -%}
  {%- endif -%}
{%- endmacro -%}

{%- macro cdf_enabled(table_name) -%}
  {%- set res = run_query("SHOW TBLPROPERTIES " ~ table_name) -%}
  {%- for row in res.rows -%}
    {%- if row[0] == 'delta.enableChangeDataFeed' -%}
      {{ return((row[1] | string | lower) == 'true') }}
    {%- endif -%}
  {%- endfor -%}
  {{ return(false) }}
{%- endmacro -%}

{%- macro latest_version(table_name) -%}
  {%- set res = run_query("DESCRIBE HISTORY " ~ table_name) -%}
  {%- set versions = [] -%}
  {%- for row in res.rows -%}
    {%- do versions.append(row[0] | int) -%}
  {%- endfor -%}
  {%- if versions | length == 0 -%}{{ return(-1) }}{%- endif -%}
  {{ return(versions | max) }}
{%- endmacro -%}

{%- macro ensure_control_table() -%}
  {%- set relation = control_relation() -%}
  {%- set path = lake_path('control', 'dbt_model_versions') -%}
  {%- set catalog_managed = (env_var('DBT_CATALOG_MANAGED', 'false') | lower) == 'true' -%}
  {%- do run_query("CREATE SCHEMA IF NOT EXISTS control") -%}
  {%- if catalog_managed -%}
    {%- do run_query(
        "CREATE TABLE IF NOT EXISTS " ~ relation ~ " "
        ~ "(model STRING, upstream STRING, last_version BIGINT, updated_at TIMESTAMP) "
        ~ "USING DELTA"
    ) -%}
  {%- else -%}
    {%- do run_query("DROP TABLE IF EXISTS " ~ relation) -%}
    {%- do run_query(
        "CREATE TABLE IF NOT EXISTS " ~ relation ~ " "
        ~ "(model STRING, upstream STRING, last_version BIGINT, updated_at TIMESTAMP) "
        ~ "USING DELTA LOCATION '" ~ path ~ "'"
    ) -%}
  {%- endif -%}
  {{ return(relation) }}
{%- endmacro -%}

{#-
  Point the models under test at the active lake. `dbt test` runs no
  materialization, so without this it would read whichever lake was built last.
-#}
{%- macro rebind_tested_models() -%}
  {%- set models = [] -%}
  {%- for node in graph.nodes.values() -%}
    {%- if node.resource_type == 'test' and node.unique_id in selected_resources -%}
      {%- for parent in node.depends_on.nodes -%}
        {%- if parent.startswith('model.') and parent not in models -%}
          {%- do models.append(parent) -%}
        {%- endif -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endfor -%}
  {%- for unique_id in models -%}
    {%- set model = graph.nodes[unique_id] -%}
    {%- do refresh_external_delta(model.schema, model.alias, lake_path(model.schema, model.alias)) -%}
  {%- endfor -%}
{%- endmacro -%}

{#- Once per dbt invocation: brand the Spark catalog with the active temp lake root. -#}
{%- macro prepare_lake_tables() -%}
  {%- do run_query("SET spark.sql.session.timeZone=UTC") -%}
  {%- set prepare_tables = var('prepare_tables', []) -%}
  {%- set catalog_managed = (env_var('DBT_CATALOG_MANAGED', 'false') | lower) == 'true' -%}
  {%- for layer, entity in prepare_tables -%}
    {%- if layer == 'bronze' -%}
      {%- do exceptions.raise_compiler_error(
          "prepare_tables must not include bronze tables: bronze is owned by CDC/reference ingestion, not dbt reset"
      ) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if flags.WHICH != 'test' -%}
    {%- if catalog_managed -%}
      {%- do ensure_control_table() -%}
    {%- elif (env_var('DBT_RESET_CATALOG', 'false') | lower) == 'true' -%}
      {%- for layer, entity in prepare_tables -%}
        {%- do run_query("DROP TABLE IF EXISTS " ~ layer ~ "." ~ entity) -%}
      {%- endfor -%}
      {%- do ensure_control_table() -%}
    {%- endif -%}
  {%- elif execute and not catalog_managed -%}
    {%- do rebind_tested_models() -%}
  {%- endif -%}
  {{ return('') }}
{%- endmacro -%}

{%- macro control_get_all(table_name, model_name) -%}
  {%- set res = run_query(
      "SELECT upstream, last_version FROM " ~ table_name
      ~ " WHERE model = '" ~ model_name ~ "'"
  ) -%}
  {%- set state = {} -%}
  {%- for row in res.rows -%}
    {%- do state.update({row[0]: row[1] | int}) -%}
  {%- endfor -%}
  {{ return(state) }}
{%- endmacro -%}

{%- macro control_get(table_name, model_name, upstream) -%}
  {%- set res = run_query(
      "SELECT last_version FROM " ~ table_name
      ~ " WHERE model = '" ~ model_name ~ "' AND upstream = '" ~ upstream ~ "'"
  ) -%}
  {%- if res.rows | length == 0 -%}{{ return(none) }}{%- endif -%}
  {{ return(res.rows[0][0] | int) }}
{%- endmacro -%}

{%- macro control_set(table_name, model_name, upstream, version) -%}
  {%- do control_set_many(table_name, model_name, [[upstream, version]]) -%}
{%- endmacro -%}

{%- macro control_set_many(table_name, model_name, updates) -%}
  {%- if updates and (updates | length) > 0 -%}
    {%- set selects = [] -%}
    {%- for update in updates -%}
      {%- do selects.append(
          "SELECT '" ~ model_name ~ "' AS model, '" ~ update[0] ~ "' AS upstream, "
          ~ update[1] ~ " AS last_version, current_timestamp() AS updated_at"
      ) -%}
    {%- endfor -%}
    {%- do run_query(
        "CREATE OR REPLACE TEMP VIEW _dbt_control_src AS "
        ~ (selects | join(' UNION ALL '))
    ) -%}
    {%- do run_query(
        "MERGE INTO " ~ table_name ~ " t USING _dbt_control_src s "
        ~ "ON t.model = s.model AND t.upstream = s.upstream "
        ~ "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    ) -%}
  {%- endif -%}
{%- endmacro -%}

{%- macro describe_columns(relation) -%}
  {%- set res = run_query("DESCRIBE TABLE " ~ relation) -%}
  {%- set cols = [] -%}
  {%- for row in res.rows -%}
    {%- set col_name = row[0] | string -%}
    {%- if col_name and not col_name.startswith('#') and row[1] -%}
      {%- do cols.append(col_name) -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(cols) }}
{%- endmacro -%}

{%- macro describe_columns_ddl(relation) -%}
  {%- set res = run_query("DESCRIBE TABLE " ~ relation) -%}
  {%- set cols = [] -%}
  {%- for row in res.rows -%}
    {%- set col_name = row[0] | string -%}
    {%- set col_type = row[1] | string -%}
    {%- if col_name and not col_name.startswith('#') and col_type -%}
      {%- do cols.append("`" ~ col_name ~ "` " ~ col_type) -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(cols | join(', ')) }}
{%- endmacro -%}

{%- macro properties_clause(props) -%}
  {%- if props and (props | length) > 0 -%}
    {%- set pairs = [] -%}
    {%- for key, value in props.items() -%}
      {%- do pairs.append("'" ~ key ~ "' = '" ~ value ~ "'") -%}
    {%- endfor -%}
    TBLPROPERTIES ({{ pairs | join(', ') }})
  {%- endif -%}
{%- endmacro -%}
