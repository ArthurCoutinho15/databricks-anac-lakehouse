-- Derivada da ANP (único lugar com granularidade de município) -- só cobre os 11
-- municípios/capitais que a tabela de preço do QAV traz (ver docs/bus_matrix.md).
with municipios as (

    select distinct municipio
    from {{ ref('stg_silver__anp_qav') }}
    where municipio is not null

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['municipio']) }} as sk_municipio,
        municipio

    from municipios

)

select * from final

union all

select
    '-1' as sk_municipio,
    'DESCONHECIDO' as municipio
