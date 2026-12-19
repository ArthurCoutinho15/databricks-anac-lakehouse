-- Dimensão gerada (sem fonte externa). Grão = hora do dia (0-23); id_hora é a própria
-- hora, não precisa de surrogate key separada (chave já é um inteiro pequeno e estável).
with horas as (
    {{ dbt_utils.generate_series(24) }}
)

select
    generated_number - 1 as id_hora,
    generated_number - 1 as hora,
    case
        when generated_number - 1 between 0 and 5 then 'madrugada'
        when generated_number - 1 between 6 and 11 then 'manhã'
        when generated_number - 1 between 12 and 17 then 'tarde'
        else 'noite'
    end as periodo_dia

from horas
