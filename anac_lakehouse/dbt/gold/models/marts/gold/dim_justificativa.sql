-- Degenerada: a tabela de-para de justificativas da ANAC ainda não foi ingerida (ver
-- DESAFIO.md, Fase 2 -- pendência registrada). Hoje quase todo código vem "N/A" na VRA;
-- `descricao` fica nula até essa fonte existir, não inventamos o de-para.
with justificativas as (

    select distinct codigo_justificativa
    from {{ ref('stg_silver__vra') }}
    where codigo_justificativa is not null

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['codigo_justificativa']) }} as sk_justificativa,
        codigo_justificativa,
        cast(null as string) as descricao

    from justificativas

)

select * from final

union all

select
    '-1' as sk_justificativa,
    'DESCONHECIDO' as codigo_justificativa,
    cast(null as string) as descricao
