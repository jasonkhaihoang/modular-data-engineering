{{ config(
    materialized='delta_cdf_merge',
    alias='voyages',
    upstream='bronze.voyages',
    keys=['voyage_id'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.voyages') }}
),
candidates as (
    select
        voyage_id,
        vessel_id,
        origin,
        dest,
        dep_planned,
        dep_actual,
        arr_planned,
        arr_actual,
        _commit_version,
        _commit_timestamp
    from src
    where voyage_id is not null
      and vessel_id is not null
      and origin in {{ locode_list() }}
      and dest in {{ locode_list() }}
      and to_timestamp(arr_actual) >= to_timestamp(dep_actual)
),
deduped as (
    select
        *,
        row_number() over (
            partition by voyage_id
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select
    voyage_id,
    vessel_id,
    origin,
    dest,
    dep_planned,
    dep_actual,
    arr_planned,
    arr_actual
from deduped
where _rn = 1
