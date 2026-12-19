-- Fato periódico. Grão: 1 hora, em 1 aeroporto (icao + data_hora).
select
    cast(date_format(c.data_hora, 'yyyyMMdd') as int) as id_data,
    hour(c.data_hora) as id_hora,
    coalesce(a.sk_aeroporto, '-1') as sk_aeroporto,
    c.icao,
    c.data_hora,
    c.temperatura_c,
    c.precipitacao_mm,
    c.vento_kmh,
    c.cobertura_nuvens_pct

from {{ ref('stg_silver__clima_aeroporto_hora') }} as c
left join {{ ref('dim_aeroporto') }} as a
    on a.icao = c.icao
