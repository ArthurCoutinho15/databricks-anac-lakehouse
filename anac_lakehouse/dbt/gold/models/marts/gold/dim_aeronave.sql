-- SCD2: histórico já resolvido na Silver via apply_changes (AUTO CDC), não refazemos
-- aqui. __START_AT/__END_AT são os nomes de coluna que o Lakeflow gera por padrão com
-- stored_as_scd_type=2 -- NÃO confirmado contra a tabela real ainda (só contra a
-- documentação); conferir o describe de silver.aeronave na primeira execução do job e
-- ajustar o nome aqui se vier diferente.
--
-- Surrogate key por (id_aeronave, __START_AT): uma linha por *versão*, não por
-- aeronave -- é o que faz o join ponto-no-tempo do fato_voo funcionar certo.
with aeronaves as (

    select * from {{ ref('stg_silver__aeronave') }}

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['id_aeronave', '__START_AT']) }} as sk_aeronave,
        id_aeronave,
        matricula,
        modelo,
        fabricante,
        assentos,
        companhia_icao,
        ano_fabricacao,
        __START_AT as vigente_desde,
        __END_AT as vigente_ate,
        __END_AT is null as e_versao_atual

    from aeronaves

)

select * from final

union all

select
    '-1' as sk_aeronave,
    'DESCONHECIDO' as id_aeronave,
    cast(null as string) as matricula,
    cast(null as string) as modelo,
    cast(null as string) as fabricante,
    cast(null as int) as assentos,
    cast(null as string) as companhia_icao,
    cast(null as int) as ano_fabricacao,
    cast(null as timestamp) as vigente_desde,
    cast(null as timestamp) as vigente_ate,
    cast(false as boolean) as e_versao_atual
