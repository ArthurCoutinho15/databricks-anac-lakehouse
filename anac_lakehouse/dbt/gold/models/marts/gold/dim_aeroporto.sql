-- Conformada: usada em papéis diferentes (origem/destino) no fato_voo, e papel único
-- no fato_clima_aeroporto_hora. Chave natural = icao (é como a VRA identifica o
-- aeroporto); silver.aeroporto já garante icao IS NOT NULL (expect_or_drop na Silver).
with aeroportos as (

    select * from {{ ref('stg_silver__aeroporto') }}

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['icao']) }} as sk_aeroporto,
        icao,
        iata,
        codigo_gps,
        codigo_local,
        nome,
        tipo_aerodromo,
        municipio,
        regiao_iso,
        pais_iso,
        continente,
        latitude,
        longitude,
        elevation_ft,
        servico_regular

    from aeroportos

)

select * from final

union all

select
    '-1' as sk_aeroporto,
    'DESCONHECIDO' as icao,
    cast(null as string) as iata,
    cast(null as string) as codigo_gps,
    cast(null as string) as codigo_local,
    'Desconhecido' as nome,
    cast(null as string) as tipo_aerodromo,
    cast(null as string) as municipio,
    cast(null as string) as regiao_iso,
    cast(null as string) as pais_iso,
    cast(null as string) as continente,
    cast(null as double) as latitude,
    cast(null as double) as longitude,
    cast(null as int) as elevation_ft,
    cast(null as boolean) as servico_regular
