-- Passthrough: a Silver já tipou/dedupou/renomeou. Staging aqui só isola o source()
-- num lugar só, não faz limpeza (ela já aconteceu fora do dbt).
select *
from {{ source('silver', 'vra') }}
