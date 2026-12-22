{{ config(
    materialized='delta_cdf_merge',
    alias='vessels_quarantine',
    upstream='bronze.vessels',
    append=true,
    quarantine=true,
    quarantine_source='silver_vessels',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.vessels') }}
),
nulls as (
    select vessel_id, imo, capacity_teu, 'null_key' as reason_code
    from src
    where vessel_id is null
),
bad_teu as (
    select vessel_id, imo, capacity_teu, 'bad_teu' as reason_code
    from src
    where vessel_id is not null
      and (capacity_teu is null or capacity_teu <= 0)
),
ranked as (
    select
        vessel_id,
        imo,
        capacity_teu,
        row_number() over (
            partition by vessel_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from src
    where vessel_id is not null
      and capacity_teu is not null
      and capacity_teu > 0
),
dupes as (
    select vessel_id, imo, capacity_teu, 'duplicate' as reason_code
    from ranked
    where _rn > 1
),
rejected as (
    select vessel_id, imo, capacity_teu, reason_code from nulls
    union all
    select vessel_id, imo, capacity_teu, reason_code from bad_teu
    union all
    select vessel_id, imo, capacity_teu, reason_code from dupes
)
select vessel_id, imo, capacity_teu, reason_code
from rejected
