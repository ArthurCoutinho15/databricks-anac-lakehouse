# Plano de ML (Fase 4) — escrito antes de qualquer feature table

## Alvo e grão

`atrasou_15min` = 1 se `atraso_partida_min > 15`, senão 0.

**Dataset de modelagem = `gold.fato_voo` filtrado a `cancelado = false` e `atraso_partida_min IS NOT NULL`.**
Voo cancelado não tem partida real -- o alvo não existe pra ele, não dá pra inventar. Fica de
fora do treino/avaliação (decisão consciente, não é vazamento nem é erro -- é outro problema,
que a `taxa_cancelamento` já cobre como métrica de BI separada).

Grão: 1 linha por voo, mesma chave do `fato_voo` (`icao_companhia` + `numero_voo` + `partida_prevista`).

## Regra de ponto-no-tempo (aplica a toda feature abaixo)

Nenhuma feature pode usar informação datada **depois** de `partida_prevista` do voo em questão.
Pra features agregadas (histórico, janela), isso significa: ao calcular a feature do voo X, só
olhar voos/observações com timestamp **estritamente anterior** a `partida_prevista` de X -- nunca
um agregado "global" que inclua o próprio futuro do voo.

## Features

| Feature | Fonte | Lógica ponto-no-tempo |
|---|---|---|
| `taxa_atraso_rota_30d` | `gold.fato_voo` | Taxa de `atrasou_15min` nos voos da mesma rota (origem+destino+companhia) com `partida_prevista` nos 30 dias **anteriores** à `partida_prevista` do voo atual. Calculado via window function com `rangeBetween`, não um agregado estático. |
| `clima_origem_*` (temperatura, precipitação, vento) | `gold.fato_clima_aeroporto_hora` | **Aproximação documentada**: o desafio pede "clima previsto", mas só temos Open-Meteo histórico (observado), não uma fonte de previsão real. Usamos o registro de clima do aeroporto de origem com `data_hora` mais próxima **anterior ou igual** a `partida_prevista` -- é o que estaria "disponível" na hora do voo, não o clima observado depois. Isso é uma simplificação válida pro propósito do exercício, documentada aqui pra não ser confundida com dado real de previsão meteorológica. |
| `clima_destino_*` | idem, aeroporto de destino | idem, mas relativo a `chegada_prevista` (é quando o voo "usaria" essa previsão) |
| `hora_partida`, `dia_semana`, `mes` | `partida_prevista` (derivado, sem fonte externa) | Puramente derivado da própria data do voo -- sem risco de vazamento. |
| `feriado` | biblioteca `holidays` (Brasil), offline, sem API paga | Calculado a partir da data (`partida_prevista.date()`), sem olhar pra frente. |
| `alta_temporada` | heurística: dezembro/janeiro e julho | Documentado como heurística simples (férias escolares/fim de ano), não uma fonte oficial de calendário turístico -- não existe entre as 6 fontes do desafio. |
| `modelo_aeronave`, `fabricante_aeronave` | `gold.dim_aeronave`, via `gold.fato_voo.sk_aeronave` | **Herda a mesma limitação sintética do `fato_voo`** (ver `docs/bus_matrix.md`, decisão 1) -- a associação voo→aeronave é inventada, então o valor preditivo real dessa feature é artificial. Mantido pra cumprir o requisito e exercitar o pipeline, não por crença de que tem sinal real. |
| `cambio_dolar_venda` | `gold.fato_indicador_economico_dia` | Cotação mais recente com `data` **anterior ou igual** à data do voo (forward-fill implícito via "pega o último valor disponível até aqui" -- resolve de uma vez a pendência de forward-fill que tínhamos deixado pra Gold). |
| `preco_qav_municipio_ano` | `gold.fato_qav_municipio_ano` | Preço do **ano anterior** ao ano do voo (o preço de 2024 só "existe" de fato depois que o ano fecha e a ANP publica o anuário seguinte -- usar o preço do mesmo ano do voo seria otimista/vazamento sutil). Join por município do aeroporto de origem (via `dim_aeroporto.municipio`). |

## Point-in-time lookups

Implementado com Feature Engineering no Unity Catalog (`FeatureEngineeringClient`), usando
`FeatureLookup` com `timestamp_lookup_key=partida_prevista` nas feature tables que têm
dimensão de tempo (clima, câmbio, taxa de atraso por rota). O ponto-no-tempo é garantido pelo
mecanismo de `create_training_set` do Databricks, não por uma junção manual que a gente teria que
confiar visualmente.

## Split

**Temporal, não aleatório** — ordenar por `partida_prevista` e cortar por período (ex.: treino até
M-3 meses, validação M-3 a M-1, teste último mês disponível). Random split vazaria informação do
futuro pro passado via as features de janela (`taxa_atraso_rota_30d` de um voo de teste poderia
"ver" voos de treino cronologicamente depois dele, se o split fosse aleatório).

## Modelos e métrica

- Baseline: regressão logística.
- Principal: gradient boosting (LightGBM).
- Classes desbalanceadas esperadas (a maioria dos voos não atrasa >15min) -- métrica principal:
  **PR-AUC** (mais informativa que ROC-AUC/accuracy sob desbalanceamento, foca na classe positiva
  que é a rara e a que importa pro negócio). Recall e F1 reportados como secundárias.
- MLflow: experimento declarado como recurso no bundle, aliases `champion`/`challenger` no modelo
  registrado no UC.

## Ordem de implementação

1. Feature tables (histórico de rota, clima, calendário, câmbio/QAV) -- cada uma testada
   isoladamente antes de montar o training set.
2. Training set via `create_training_set` com os `FeatureLookup`s.
3. Split temporal + baseline (regressão logística) rastreado no MLflow.
4. Gradient boosting (LightGBM), comparado ao baseline.
5. Registro no UC com aliases, job de batch scoring.
