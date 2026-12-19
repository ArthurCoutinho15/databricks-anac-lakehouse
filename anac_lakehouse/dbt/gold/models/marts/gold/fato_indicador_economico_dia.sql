-- Grão: 1 valor de série (câmbio ou IPCA), na sua data de referência nativa -- diária
-- pro câmbio, mensal pro IPCA. Grãos diferentes na mesma tabela de propósito (ver
-- docs/bus_matrix.md, decisão 2); filtrar por serie_nome antes de agregar.
-- `data` fica degenerada (sem FK pra dim_data) pelo mesmo motivo.
select
    codigo,
    serie_nome,
    data,
    valor
from {{ ref('stg_silver__bcb') }}
