{#
  SCD2 history materialization driven by the upstream Delta CDF.

  The model SQL returns the latest row per natural key from the change window
  (its CDF temp view). The destination carries `valid_from`, `valid_to` and
  `is_current`. On an incremental run:
    - current rows whose attributes changed are closed (`valid_to`,
      `is_current=false`),
    - new current versions are inserted for rows that differ from the current
      version; unchanged rows add no version,
    - the control table advances to the processed upstream version.
#}
{% materialization delta_scd2, adapter='spark' %}
  {%- set model_name = model.name -%}
  {%- set schema_name = this.schema -%}
  {%- set identifier = this.identifier -%}
  {%- set dest_path = lake_path(schema_name, identifier) -%}
  {%- set dest = schema_name ~ "." ~ identifier -%}
  {%- set catalog_managed = (env_var('DBT_CATALOG_MANAGED', 'false') | lower) == 'true' -%}
  {%- set props = config.get('table_properties', {}) -%}
  {%- set uniform_keys = ['delta.enableIcebergCompatV2', 'delta.enableIcebergCompatV3', 'delta.universalFormat.enabledFormats', 'delta.columnMapping.mode'] -%}
  {%- set base_props = {} -%}
  {%- set uniform_props = {} -%}
  {%- for key, value in props.items() -%}
    {%- if key in uniform_keys -%}
      {%- if catalog_managed and key == 'delta.enableIcebergCompatV2' -%}
        {%- do uniform_props.update({'delta.enableIcebergCompatV3': 'true'}) -%}
      {%- else -%}
        {%- do uniform_props.update({key: value}) -%}
      {%- endif -%}
    {%- else -%}
      {%- do base_props.update({key: value}) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- set all_props = {} -%}
  {%- for key, value in base_props.items() -%}{%- do all_props.update({key: value}) -%}{%- endfor -%}
  {%- for key, value in uniform_props.items() -%}{%- do all_props.update({key: value}) -%}{%- endfor -%}
  {%- set keys = config.get('keys', []) -%}
  {%- set attrs = config.get('attributes', []) -%}
  {%- set upstream = config.get('upstream') -%}
  {%- set control = control_relation() -%}
  {%- set last = control_get(control, model_name, upstream) -%}
  {%- set rebuild = should_full_refresh() or last is none or (catalog_managed and not relation_exists(dest)) -%}
  {%- set parts = upstream.split('.') -%}
  {%- set layer = parts[0] -%}
  {%- set entity = parts[1] -%}
  {%- if not catalog_managed -%}
    {%- do refresh_external_delta(layer, entity, lake_path(layer, entity)) -%}
  {%- endif -%}
  {%- set latest = latest_version(upstream) -%}
  {%- set view = cdf_changes(upstream) -%}
  {%- if rebuild -%}
    {%- set source_sql = "SELECT *, cast(-1 as bigint) AS _commit_version, current_timestamp() AS _commit_timestamp FROM " ~ upstream -%}
  {%- elif latest >= (last + 1) -%}
    {%- set source_sql = "SELECT * FROM table_changes('" ~ upstream ~ "', " ~ (last + 1) ~ ", " ~ latest ~ ")" -%}
  {%- else -%}
    {%- set source_sql = "SELECT * FROM " ~ upstream ~ " WHERE false" -%}
  {%- endif -%}
  {%- do run_query("CREATE OR REPLACE TEMP VIEW " ~ view ~ " AS " ~ source_sql) -%}
  {%- if not rebuild and latest < (last + 1) -%}
    {%- if not catalog_managed -%}
      {%- do run_query(
          "CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'"
      ) -%}
    {%- endif -%}
    {%- call statement('main') -%}SELECT 1{%- endcall -%}
    {{ return({'relations': [this]}) }}
  {%- endif -%}

  {%- set result_view = model_name ~ '__result' -%}
  {%- do run_query(
      "CREATE OR REPLACE TEMP VIEW " ~ result_view ~ " AS SELECT DISTINCT * FROM (" ~ compiled_code ~ ") q"
  ) -%}
  {%- set control_updates = [] -%}
  {%- if latest >= 0 -%}
    {%- do control_updates.append([upstream, latest]) -%}
  {%- endif -%}

  {%- if rebuild -%}
    {%- if catalog_managed -%}
      {%- if relation_exists(dest) -%}
        {%- set main_sql = "INSERT OVERWRITE TABLE " ~ dest ~ " SELECT q.*, current_timestamp() AS valid_from, cast(null as timestamp) AS valid_to, true AS is_current FROM " ~ result_view ~ " q" -%}
      {%- else -%}
        {%- do run_query(
            "CREATE TABLE " ~ dest ~ " (" ~ describe_columns_ddl(result_view)
            ~ ", `valid_from` TIMESTAMP, `valid_to` TIMESTAMP, `is_current` BOOLEAN) "
            ~ "USING DELTA " ~ properties_clause(all_props)
        ) -%}
        {%- set main_sql = "INSERT INTO " ~ dest ~ " SELECT q.*, current_timestamp() AS valid_from, cast(null as timestamp) AS valid_to, true AS is_current FROM " ~ result_view ~ " q" -%}
      {%- endif -%}
    {%- else -%}
      {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
      {%- set main_sql = "CREATE OR REPLACE TABLE " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "' " ~ properties_clause(base_props) ~ " AS SELECT q.*, current_timestamp() AS valid_from, cast(null as timestamp) AS valid_to, true AS is_current FROM " ~ result_view ~ " q" -%}
    {%- endif -%}
    {%- call statement('main') -%}{{ main_sql }}{%- endcall -%}
    {%- if not catalog_managed and uniform_props | length > 0 -%}
      {%- do run_query("ALTER TABLE " ~ dest ~ " SET " ~ properties_clause(uniform_props)) -%}
    {%- endif -%}
  {%- else -%}
    {%- if not catalog_managed -%}
      {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
      {%- do run_query("CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'") -%}
    {%- endif -%}
    {%- set key_match = [] -%}
    {%- for key in keys -%}
      {%- do key_match.append("t." ~ key ~ " = c." ~ key) -%}
    {%- endfor -%}
    {%- set diffs = [] -%}
    {%- for attr in attrs -%}
      {%- do diffs.append("NOT (t." ~ attr ~ " <=> c." ~ attr ~ ")") -%}
    {%- endfor -%}
    {%- set on_keys = key_match | join(' AND ') -%}
    {%- if diffs | length > 0 -%}
      {%- set changed = "(" ~ (diffs | join(' OR ')) ~ ")" -%}
      {%- do run_query(
          "MERGE INTO " ~ dest ~ " t USING " ~ result_view ~ " c ON " ~ on_keys
          ~ " AND t.is_current = true AND " ~ changed
          ~ " WHEN MATCHED THEN UPDATE SET valid_to = current_timestamp(), is_current = false"
      ) -%}
    {%- endif -%}
    {%- set same = [] -%}
    {%- for attr in attrs -%}
      {%- do same.append("t." ~ attr ~ " <=> c." ~ attr) -%}
    {%- endfor -%}
    {%- set still_current = on_keys ~ (" AND " ~ (same | join(' AND ')) if same | length > 0 else "") -%}
    {%- set main_sql = "INSERT INTO " ~ dest ~ " SELECT c.*, current_timestamp() AS valid_from, cast(null as timestamp) AS valid_to, true AS is_current FROM " ~ result_view ~ " c WHERE NOT EXISTS (SELECT 1 FROM " ~ dest ~ " t WHERE t.is_current = true AND " ~ still_current ~ ")" -%}
    {%- call statement('main') -%}{{ main_sql }}{%- endcall -%}
  {%- endif -%}

  {%- do control_set_many(control, model_name, control_updates) -%}
  {{ return({'relations': [this]}) }}
{% endmaterialization %}
