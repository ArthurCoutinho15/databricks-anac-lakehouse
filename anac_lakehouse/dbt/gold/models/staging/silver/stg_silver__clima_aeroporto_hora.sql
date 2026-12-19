select *
from {{ source('silver', 'clima_aeroporto_hora') }}
