-- SCD2: histórico já resolvido na Silver via apply_changes (AUTO CDC), não refazemos
-- aqui. A ordenação das versões usa sequence_num (fonte de verdade do gerador), não
-- event_ts (propositalmente corrompido em ~2% dos eventos -- ver frota_generator.py).
--
-- __START_AT/__END_AT (gerados pelo apply_changes) NÃO servem pra vigente_desde/
-- vigente_ate: confirmado rodando o job de verdade que vêm como BIGINT (refletem o tipo
-- do sequence_by, que é sequence_num, não um timestamp) -- um UNION contra o membro
-- desconhecido (TIMESTAMP) quebrou com INCOMPATIBLE_COLUMN_TYPE. Em vez disso, calculamos
-- vigente_desde/vigente_ate a partir do próprio event_ts da linha (que sobrevive no
-- target, não foi excluído pelo apply_changes) via lead() ordenado por sequence_num --
-- fica em TIMESTAMP de verdade, comparável com partida_prevista no fato_voo, ao custo de
-- ~2% de imprecisão herdada da corrupção proposital do gerador (aceitável: o que importa
-- pro join ponto-no-tempo é a ordem relativa das versões, que sequence_num garante).
with aeronaves as (

    select
        *,
        lead(event_ts) over (
            partition by id_aeronave
            order by sequence_num
        ) as proxima_versao_em

    from {{ ref('stg_silver__aeronave') }}

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['id_aeronave', 'sequence_num']) }} as sk_aeronave,
        id_aeronave,
        matricula,
        modelo,
        fabricante,
        assentos,
        companhia_icao,
        ano_fabricacao,
        event_ts as vigente_desde,
        proxima_versao_em as vigente_ate,
        proxima_versao_em is null as e_versao_atual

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
