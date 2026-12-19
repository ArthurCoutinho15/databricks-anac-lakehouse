-- SCD2 já aplicado na Silver (apply_changes); staging só repassa __START_AT/__END_AT.
select *
from {{ source('silver', 'aeronave') }}
