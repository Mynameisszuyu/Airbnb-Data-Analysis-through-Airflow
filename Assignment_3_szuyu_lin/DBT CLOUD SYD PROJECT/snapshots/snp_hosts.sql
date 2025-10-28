{% snapshot snp_hosts %}
{{
  config(
    target_schema = 'silver',
    unique_key    = 'host_id',
    strategy      = 'timestamp',
    updated_at    = var('hosts_updated_at_col', 'updated_at'),
    invalidate_hard_deletes = true
  )
}}
select
  host_id,
  host_is_superhost,
  host_neighbourhood,
  updated_at
from {{ ref('hosts_staging') }}
{% endsnapshot %}