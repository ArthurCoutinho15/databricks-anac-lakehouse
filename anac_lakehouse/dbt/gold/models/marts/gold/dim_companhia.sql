-- Degenerada: nenhuma das 6 fontes é um cadastro de companhias aéreas. Derivada dos
-- ICAOs distintos vistos na VRA (quem voou) e na frota sintética (quem opera aeronave),
-- pra cobrir companhias que apareçam em uma fonte e não na outra.
with vra_companhias as (

    select distinct icao_companhia as codigo_icao
    from {{ ref('stg_silver__vra') }}
    where icao_companhia is not null

),

frota_companhias as (

    select distinct companhia_icao as codigo_icao
    from {{ ref('stg_silver__aeronave') }}
    where companhia_icao is not null

),

companhias as (

    select codigo_icao from vra_companhias
    union
    select codigo_icao from frota_companhias

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['codigo_icao']) }} as sk_companhia,
        codigo_icao

    from companhias

)

select * from final

union all

select
    '-1' as sk_companhia,
    'DESCONHECIDO' as codigo_icao
