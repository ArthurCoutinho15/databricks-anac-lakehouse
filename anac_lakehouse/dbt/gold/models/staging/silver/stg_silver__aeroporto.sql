select *
from {{ source('silver', 'aeroporto') }}
