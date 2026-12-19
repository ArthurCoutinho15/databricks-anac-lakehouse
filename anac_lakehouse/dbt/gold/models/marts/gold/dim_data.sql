-- Dimensão gerada (sem fonte externa). 2000-01-01 cobre o início do histórico real da
-- VRA (o índice da ANAC tem pastas desde 2000); 2030-12-31 dá margem de alguns anos.
with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2000-01-01' as date)",
        end_date="cast('2030-12-31' as date)"
    ) }}
),

enriched as (

    select
        date_day as data,
        year(date_day) as ano,
        month(date_day) as mes,
        day(date_day) as dia,
        quarter(date_day) as trimestre,
        dayofweek(date_day) as dia_semana  -- 1=domingo .. 7=sábado (convenção Spark)

    from spine

)

select
    cast(date_format(data, 'yyyyMMdd') as int) as id_data,
    data,
    ano,
    mes,
    dia,
    trimestre,
    dia_semana,
    case dia_semana
        when 1 then 'domingo'
        when 2 then 'segunda-feira'
        when 3 then 'terça-feira'
        when 4 then 'quarta-feira'
        when 5 then 'quinta-feira'
        when 6 then 'sexta-feira'
        when 7 then 'sábado'
    end as nome_dia_semana,
    case mes
        when 1 then 'janeiro' when 2 then 'fevereiro' when 3 then 'março'
        when 4 then 'abril' when 5 then 'maio' when 6 then 'junho'
        when 7 then 'julho' when 8 then 'agosto' when 9 then 'setembro'
        when 10 then 'outubro' when 11 then 'novembro' when 12 then 'dezembro'
    end as nome_mes,
    dia_semana in (1, 7) as fim_de_semana

from enriched
