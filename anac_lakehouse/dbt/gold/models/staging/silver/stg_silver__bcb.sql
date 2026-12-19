select *
from {{ source('silver', 'bcb') }}
