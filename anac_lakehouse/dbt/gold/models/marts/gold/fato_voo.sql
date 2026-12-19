-- Grão: 1 voo, na sua data prevista de partida (icao_companhia + numero_voo +
-- partida_prevista). sk_aeronave é SINTÉTICO -- a VRA não tem matrícula de aeronave em
-- nenhuma coluna (ver docs/bus_matrix.md, decisão 1). Escolhemos deterministicamente,
-- via hash, entre as aeronaves da mesma companhia vigentes (SCD2) na data do voo -- só
-- pra exercitar o join ponto-no-tempo, não é um dado real.

with voos as (

    select
        *,
        {{ dbt_utils.generate_surrogate_key(['icao_companhia', 'numero_voo', 'partida_prevista']) }} as chave_voo
    from {{ ref('stg_silver__vra') }}

),

aeronaves_vigentes as (

    select *
    from {{ ref('dim_aeronave') }}
    where sk_aeronave != '-1'

),

candidatos_aeronave as (

    select
        v.chave_voo,
        a.sk_aeronave,
        row_number() over (
            partition by v.chave_voo
            order by md5(concat(v.chave_voo, a.sk_aeronave))
        ) as rn
    from voos v
    inner join aeronaves_vigentes a
        on a.companhia_icao = v.icao_companhia
        and v.partida_prevista >= a.vigente_desde
        and (a.vigente_ate is null or v.partida_prevista < a.vigente_ate)

),

aeronave_escolhida as (

    select chave_voo, sk_aeronave
    from candidatos_aeronave
    where rn = 1

)

select
    v.chave_voo,
    cast(date_format(v.partida_prevista, 'yyyyMMdd') as int) as id_data,
    hour(v.partida_prevista) as id_hora,
    coalesce(origem.sk_aeroporto, '-1') as sk_aeroporto_origem,
    coalesce(destino.sk_aeroporto, '-1') as sk_aeroporto_destino,
    coalesce(comp.sk_companhia, '-1') as sk_companhia,
    coalesce(aer.sk_aeronave, '-1') as sk_aeronave,
    coalesce(just.sk_justificativa, '-1') as sk_justificativa,
    v.icao_companhia,
    v.numero_voo,
    v.icao_aerodromo_origem,
    v.icao_aerodromo_destino,
    v.partida_prevista,
    v.partida_real,
    v.chegada_prevista,
    v.chegada_real,
    v.situacao_voo,
    v.atraso_partida_min,
    v.atraso_chegada_min,
    v.cancelado

from voos v
left join aeronave_escolhida aer
    on aer.chave_voo = v.chave_voo
left join {{ ref('dim_aeroporto') }} as origem
    on origem.icao = v.icao_aerodromo_origem
left join {{ ref('dim_aeroporto') }} as destino
    on destino.icao = v.icao_aerodromo_destino
left join {{ ref('dim_companhia') }} as comp
    on comp.codigo_icao = v.icao_companhia
left join {{ ref('dim_justificativa') }} as just
    on just.codigo_justificativa = v.codigo_justificativa
