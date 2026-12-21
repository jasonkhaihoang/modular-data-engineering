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
  {%- set keys = config.get('keys', []) -%}
  {%- set attrs = config.get('attributes', []) -%}
  {%- set upstream = config.get('upstream') -%}
  {%- set control = control_relation() -%}
  {%- set last = control_get(control, model_name, upstream) -%}
  {%- set rebuild = should_full_refresh() or last is none -%}
  {%- set parts = upstream.split('.') -%}
  {%- set layer = parts[0] -%}
  {%- set entity = parts[1] -%}
  {%- do refresh_external_delta(layer, entity, lake_path(layer, entity)) -%}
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
  {%- set dest = schema_name ~ "." ~ identifier -%}
  {%- if not rebuild and latest < (last + 1) -%}
    {%- do run_query(
        "CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'"
    ) -%}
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
    {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
    {%- set main_sql = "CREATE OR REPLACE TABLE " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "' AS SELECT q.*, current_timestamp() AS valid_from, cast(null as timestamp) AS valid_to, true AS is_current FROM " ~ result_view ~ " q" -%}
    {%- call statement('main') -%}{{ main_sql }}{%- endcall -%}
  {%- else -%}
    {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
    {%- do run_query("CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'") -%}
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
