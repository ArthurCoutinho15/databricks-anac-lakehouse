-- Grão: preço médio do QAV, por município e ano. `ano` fica degenerado (sem FK pra
-- dim_data -- grão anual não bate com uma dimensão de calendário diária).
select
    q.ano,
    coalesce(m.sk_municipio, '-1') as sk_municipio,
    q.municipio,
    q.preco_medio_qav_brl_l
from {{ ref('stg_silver__anp_qav') }} as q
left join {{ ref('dim_municipio') }} as m
    on m.municipio = q.municipio
