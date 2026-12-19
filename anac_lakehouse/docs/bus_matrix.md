# Bus matrix e granularidade dos fatos

Escrito antes de qualquer código da Gold, como o `DESAFIO.md` pede.

## Decisões que afetam a matriz (ler antes do resto)

1. **`fato_voo` ↔ `dim_aeronave` é um join sintético, não um dado real.** A VRA (ANAC) não
   traz matrícula/registro de aeronave em nenhuma coluna — confirmado olhando o schema real
   da `silver.vra` (`icao_companhia`, `numero_voo`, origem/destino, horários, situação,
   justificativa; nada de aeronave). A `dim_aeronave` só existe porque a frota é sintética
   (requisito do próprio desafio, pensado pra treinar CDC/SCD2, não pra ser fiel à realidade).
   Então a atribuição voo→aeronave na Gold vai ser **determinística mas inventada**: hash de
   `(icao_companhia, numero_voo, partida_prevista)` escolhendo entre as aeronaves daquela
   companhia vigentes (SCD2) naquela data. Isso é o oposto da postura que tomamos com a ANP
   ("não inventar dado") -- a diferença é que aqui a fonte de verdade (frota) já é sintética
   por definição; inventar o *link* é a única forma de ter algo pra exercitar o ponto-no-tempo,
   e vou deixar isso documentado em todo lugar que usar essa coluna, pra nunca ser lido como
   dado real.
2. **`fato_qav` e o indicador econômico (câmbio/IPCA) não têm um FK de `dim_data` de
   verdade.** QAV é anual por município; câmbio é diário; IPCA é mensal. Uma dimensão de
   data é feita pra grão diário -- forçar esses fatos a apontar pra uma linha de `dim_data`
   seria fingir uma precisão que não existe. Em vez disso, `ano`/`mes`/`data` ficam como
   atributo degenerado direto no fato (padrão Kimball legítimo quando o grão não bate com a
   dimensão de calendário).
3. **Essas duas tabelas (câmbio/IPCA e QAV) não estão na "sugestão mínima" do `DESAFIO.md`**,
   mas a pergunta de negócio ("quanto o preço do querosene e o câmbio se relacionam com
   cancelamentos?") não dá pra responder sem elas existirem em algum lugar queryable. Entram
   como fatos extras, grão explícito abaixo.
4. **`dim_companhia` e `dim_justificativa` não vêm de fonte própria** -- não existe cadastro
   de companhias nem de códigos de justificativa entre as 6 fontes ingeridas. Viram dimensões
   degeneradas por enquanto: `dim_companhia` derivada dos ICAOs distintos vistos na
   `silver.vra`/`silver.aeronave`; `dim_justificativa` derivada dos códigos distintos vistos
   na `silver.vra` (hoje quase todo `N/A`, já que não ingerimos a tabela de-para da ANAC —
   pendência já registrada na Fase 2 do `DESAFIO.md`). Ambas ganham um membro `-1`
   ("desconhecido") pra chave órfã, como o desafio pede.

## Grão de cada fato

| Fato | Grão (1 linha =) | Chave de negócio |
|---|---|---|
| `fato_voo` | um voo, na sua data **prevista** de partida | `icao_companhia` + `numero_voo` + `partida_prevista` |
| `fato_clima_aeroporto_hora` | uma hora, em um aeroporto | `icao` + `data_hora` |
| `fato_indicador_economico_dia` | um valor de série (câmbio ou IPCA), na sua data de referência nativa (diária pro câmbio, mensal pro IPCA -- grãos diferentes na mesma tabela, filtrar por `serie_nome`) | `codigo` + `data` |
| `fato_qav_municipio_ano` | preço médio do QAV, por município e ano | `municipio` + `ano` |

## Bus matrix

`X` = usa a dimensão como FK de verdade. `(degenerado)` = atributo solto no fato, sem FK de dimensão de calendário (ver decisão 2 acima). `(sintético)` = join inventado (ver decisão 1).

| Fato \ Dimensão | `dim_data` | `dim_hora` | `dim_aeroporto` (origem) | `dim_aeroporto` (destino) | `dim_companhia` | `dim_aeronave` | `dim_justificativa` | `dim_municipio` |
|---|---|---|---|---|---|---|---|---|
| `fato_voo` | X | X | X | X | X | X (sintético) | X | |
| `fato_clima_aeroporto_hora` | X | X | X (papel único, "aeroporto") | | | | | |
| `fato_indicador_economico_dia` | (degenerado) | | | | | | | |
| `fato_qav_municipio_ano` | (degenerado) | | | | | | | X |

Observação sobre `dim_aeroporto` no `fato_clima_aeroporto_hora`: é a mesma dimensão
conformada do `fato_voo`, só que usada num papel só (não tem origem/destino pra clima).

## Dimensões: fonte e tipo de manutenção

| Dimensão | Fonte | SCD | Observação |
|---|---|---|---|
| `dim_data` | gerada (spine de calendário) | — | sem fonte externa |
| `dim_hora` | gerada (0-23) | — | sem fonte externa |
| `dim_aeroporto` | `silver.aeroporto` (OurAirports) | SCD1 (overwrite) | conformada, role-playing origem/destino no `fato_voo` |
| `dim_companhia` | derivada de `silver.vra`/`silver.aeronave` | SCD1 | degenerada, sem cadastro próprio |
| `dim_aeronave` | `silver.aeronave` (frota sintética) | **SCD2** | já materializada via `apply_changes`; Gold só adiciona a surrogate key |
| `dim_justificativa` | derivada de `silver.vra` | SCD1 | degenerada, maioria `N/A` até a tabela de-para da ANAC ser ingerida |
| `dim_municipio` | derivado de `silver.anp_qav` | SCD1 | só os 11 municípios cobertos pela ANP |

## Próximo passo

Com isso escrito, a ordem de implementação vai ser: dimensões primeiro (`dim_data`/`dim_hora`
são as mais simples, sem dependência), depois `dim_aeroporto`/`dim_companhia`/`dim_justificativa`/
`dim_municipio`, depois `dim_aeronave` (surrogate key sobre o que já existe), e só então os fatos
(que precisam de todas as dimensões resolvidas pra fazer os lookups de surrogate key).
