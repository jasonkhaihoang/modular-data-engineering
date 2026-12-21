{#
  Incremental Delta model materialization driven by the upstream Delta CDF.

  For each configured upstream (`upstream` or `upstreams` list of
  `<layer>.<entity>` logical names) the materialization:
    1. refreshes a Delta-table pointer in the Spark catalog for the lake path,
    2. reads the last processed version from the control table,
    3. exposes only the unprocessed CDF window (`table_changes`) as a temp view
       named after the model (see `cdf_changes` macro),
    4. runs the model SQL, routes it into the destination Delta table with a
       natural-key MERGE (or append for quarantine models), and
    5. advances the control table to the processed upstream version.

  Full refresh (`dbt run --full-refresh`) reads the full upstream tables and
  replaces the destination so a rebuild matches a fresh run.

  `on-run-start` executes `prepare_lake_tables()` once per dbt run/build to
  create schemas and brand the Spark catalog with the active lake root.
#}
{% materialization delta_cdf_merge, adapter='spark' %}
  {%- set model_name = model.name -%}
  {%- set schema_name = this.schema -%}
  {%- set identifier = this.identifier -%}
  {%- set dest_path = lake_path(schema_name, identifier) -%}
  {%- set props = config.get('table_properties', {}) -%}
  {%- set uniform_keys = ['delta.enableIcebergCompatV2', 'delta.universalFormat.enabledFormats'] -%}
  {%- set base_props = {} -%}
  {%- set uniform_props = {} -%}
  {%- for key, value in props.items() -%}
    {%- if key in uniform_keys -%}
      {%- do uniform_props.update({key: value}) -%}
    {%- else -%}
      {%- do base_props.update({key: value}) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- set keys = config.get('keys', []) -%}
  {%- set append = config.get('append', false) -%}
  {%- set is_quarantine = config.get('quarantine', false) -%}
  {%- set quarantine_source = config.get('quarantine_source', schema_name ~ '_' ~ identifier) -%}
  {%- set upstreams = config.get('upstreams') -%}
  {%- if upstreams is none -%}
    {%- set upstreams = [config.get('upstream')] -%}
  {%- endif -%}

  {%- set control = 'control.dbt_model_versions' -%}
  {%- set control_state = control_get_all(control, model_name) -%}

  {#- Read control state first to decide first load vs incremental. -#}
  {%- set history = [] -%}
  {%- set flags = namespace(has_control=false) -%}
  {%- for upstream in upstreams -%}
    {%- if upstream in control_state -%}
      {%- set last = control_state[upstream] -%}
      {%- set flags.has_control = true -%}
    {%- else -%}
      {%- set last = none -%}
    {%- endif -%}
    {%- do history.append([upstream, last]) -%}
  {%- endfor -%}
  {%- set rebuild = should_full_refresh() or (not flags.has_control) -%}

  {#- Build one input temp view per upstream. -#}
  {%- set control_updates = [] -%}
  {%- set steps = namespace(any_changes=rebuild) -%}
  {%- for entry in history -%}
    {%- set upstream = entry[0] -%}
    {%- set last = entry[1] -%}
    {%- set parts = upstream.split('.') -%}
    {%- set layer = parts[0] -%}
    {%- set entity = parts[1] -%}
    {%- do refresh_external_delta(layer, entity, lake_path(layer, entity)) -%}
    {%- set latest = latest_version(upstream) -%}
    {%- set view_name = cdf_changes(upstream) -%}
    {%- if rebuild -%}
      {%- set source_sql = "SELECT *, cast(-1 as bigint) AS _commit_version, current_timestamp() AS _commit_timestamp FROM " ~ upstream -%}
    {%- elif last is none -%}
      {%- if cdf_enabled(upstream) -%}
        {%- set source_sql = "SELECT * FROM table_changes('" ~ upstream ~ "', 0, " ~ latest ~ ")" -%}
        {%- set steps.any_changes = true -%}
      {%- else -%}
        {#- Legacy upstream without CDF: bootstrap from a full snapshot. -#}
        {%- set source_sql = "SELECT *, cast(-1 as bigint) AS _commit_version, current_timestamp() AS _commit_timestamp FROM " ~ upstream -%}
        {%- set steps.any_changes = true -%}
      {%- endif -%}
    {%- elif latest >= (last + 1) -%}
      {%- set source_sql = "SELECT * FROM table_changes('" ~ upstream ~ "', " ~ (last + 1) ~ ", " ~ latest ~ ")" -%}
      {%- set steps.any_changes = true -%}
    {%- else -%}
      {%- set source_sql = "SELECT * FROM " ~ upstream ~ " WHERE false" -%}
    {%- endif -%}
    {%- do run_query("CREATE OR REPLACE TEMP VIEW " ~ view_name ~ " AS " ~ source_sql) -%}
    {%- if latest >= 0 -%}
      {%- do control_updates.append([upstream, latest]) -%}
    {%- endif -%}
  {%- endfor -%}

  {%- if not steps.any_changes -%}
    {#- The lake catalog is branded per invocation; ensure the destination
        relation still resolves for dbt tests even when there are no changes. -#}
    {%- do run_query(
        "CREATE TABLE IF NOT EXISTS " ~ schema_name ~ "." ~ identifier
        ~ " USING DELTA LOCATION '" ~ dest_path ~ "'"
    ) -%}
    {#- dbt requires the `main` statement to be called even on a no-op run. -#}
    {%- call statement('main') -%}SELECT 1{%- endcall -%}
    {{ return({'relations': [this]}) }}
  {%- endif -%}

  {#- Run the model SQL on the change window into a result temp view. -#}
  {%- set result_view = model_name ~ '__result' -%}
  {%- if is_quarantine -%}
    {%- do run_query(
        "CREATE OR REPLACE TEMP VIEW " ~ result_view ~ " AS "
        ~ "SELECT q.*, current_timestamp() AS rejected_at, '" ~ quarantine_source ~ "' AS source_table "
        ~ "FROM (" ~ compiled_code ~ ") q"
    ) -%}
  {%- else -%}
    {#- DISTINCT guards natural-key MERGE against duplicate CDF-window rows. -#}
    {%- do run_query(
        "CREATE OR REPLACE TEMP VIEW " ~ result_view ~ " AS "
        ~ "SELECT DISTINCT * FROM (" ~ compiled_code ~ ") q"
    ) -%}
  {%- endif -%}

  {%- set dest = schema_name ~ "." ~ identifier -%}
  {%- set main_sql = "" -%}
  {%- set alter_sql = "" -%}
  {%- if rebuild -%}
    {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
    {%- set main_sql = "CREATE OR REPLACE TABLE " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "' " ~ properties_clause(base_props) ~ " AS SELECT * FROM " ~ result_view -%}
    {%- if uniform_props | length > 0 -%}
      {#- Enabling UniForm after the table/data exist triggers Iceberg metadata conversion. -#}
      {%- set alter_sql = "ALTER TABLE " ~ dest ~ " SET " ~ properties_clause(uniform_props) -%}
    {%- endif -%}
  {%- elif append -%}
    {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
    {%- do run_query("CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'") -%}
    {%- set main_sql = "INSERT INTO TABLE " ~ dest ~ " SELECT * FROM " ~ result_view -%}
  {%- else -%}
    {%- do run_query("DROP TABLE IF EXISTS " ~ dest) -%}
    {%- do run_query("CREATE TABLE IF NOT EXISTS " ~ dest ~ " USING DELTA LOCATION '" ~ dest_path ~ "'") -%}
    {%- set conditions = [] -%}
    {%- for key in keys -%}
      {%- do conditions.append("t." ~ key ~ " = s." ~ key) -%}
    {%- endfor -%}
    {%- set main_sql = "MERGE INTO " ~ dest ~ " t USING " ~ result_view ~ " s ON " ~ (conditions | join(' AND ')) ~ " WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" -%}
  {%- endif -%}
  {%- call statement('main') -%}{{ main_sql }}{%- endcall -%}
  {%- if alter_sql != "" -%}
    {%- do run_query(alter_sql) -%}
  {%- endif -%}

  {%- do control_set_many(control, model_name, control_updates) -%}

  {{ return({'relations': [this]}) }}
{% endmaterialization %}
