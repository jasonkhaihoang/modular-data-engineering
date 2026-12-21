{{ config(
    materialized='delta_scd2',
    alias='port_reference_history',
    upstream='bronze.cppi',
    keys=['locode', 'year'],
    attributes=['rank', 'score'],
    tags=['silver']
) }}

with src as (
    select * from {{ cdf_changes('bronze.cppi') }}
),
candidates as (
    select
        locode,
        year,
        rank,
        score,
        _commit_version,
        _commit_timestamp
    from src
    where locode is not null
      and year is not null
),
deduped as (
    select
        *,
        row_number() over (
            partition by locode, year
            order by _commit_version desc, _commit_timestamp desc
        ) as _rn
    from candidates
)
select locode, year, rank, score
from deduped
where _rn = 1
