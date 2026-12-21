{{ config(
    materialized='delta_cdf_merge',
    alias='voyages_quarantine',
    upstream='bronze.voyages',
    append=true,
    quarantine=true,
    quarantine_source='silver_voyages',
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.voyages') }}
),
source_columns as (
    select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
           _commit_version, _commit_timestamp
    from src
),
nulls as (
    select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
           'null_key' as reason_code
    from source_columns
    where voyage_id is null or vessel_id is null
),
bad_loc as (
    select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
           'invalid_locode' as reason_code
    from source_columns
    where voyage_id is not null
      and vessel_id is not null
      and (origin is null or dest is null
           or origin not in {{ locode_list() }} or dest not in {{ locode_list() }})
),
bad_time as (
    select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
           'arr_before_dep' as reason_code
    from source_columns
    where voyage_id is not null
      and vessel_id is not null
      and origin in {{ locode_list() }}
      and dest in {{ locode_list() }}
      and to_timestamp(arr_actual) < to_timestamp(dep_actual)
),
ranked as (
    select
        voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
        row_number() over (
            partition by voyage_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from source_columns
    where voyage_id is not null
      and vessel_id is not null
      and origin in {{ locode_list() }}
      and dest in {{ locode_list() }}
      and to_timestamp(arr_actual) >= to_timestamp(dep_actual)
),
dupes as (
    select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
           'duplicate' as reason_code
    from ranked
    where _rn > 1
),
rejected as (
    select * from nulls
    union all
    select * from bad_loc
    union all
    select * from bad_time
    union all
    select * from dupes
)
select voyage_id, vessel_id, origin, dest, dep_planned, dep_actual, arr_planned, arr_actual,
       reason_code
from rejected
