# ONE-PAGE · Evolução do Baseline de Detecção de Anomalias — P2 · Clientes
**Squad 2 · Empregadados · Dezembro/2026 · Leandro e Kauan**
**Modelo:** Isolation Forest (não supervisionado, `StandardScaler`, `random_state=42`) · **Base:** 363 clientes (`gold_features_clientes`)

| **19 → 11 anomalias** | **5,23% → 3,03% da base** | **Score médio −0,0325 → −0,035** | **0 anomalias novas** |
| --- | --- | --- | --- |
| volume caiu 42% | alertas mais seletivos | alertas remanescentes mais extremos | as 11 da v2 são subconjunto das 19 da v1 |

## O que mudou (v1 → v2)

| | **v1 · Baseline** | **v2 · Evolução** |
| --- | --- | --- |
| Features (6 → 7) | `tamanho_prefixo_email`, `is_email_temporario`, `categoria_provedor_num`, `hora_cadastro`, `cadastro_fim_de_semana`, `flag_atualizacao_anterior_cadastro` | v1 **+ `cadastro_madrugada`** (nova feature derivada: cadastro antes das 6h) |
| `n_estimators` | 100 | **300** |
| `contamination` | 0,05 | **0,03** |
| Anomalias | 19 (5,23%) | **11 (3,03%)** |
| Score médio das anomalias | −0,0325 | **−0,035** |

**Movimento:** 11 mantiveram a anomalia · 8 saíram (ruído removido) · 0 novas — a v2 não “achou menos por acaso”, ela trocou volume por precisão.

## Como a melhora foi comprovada (modelo não supervisionado — não há rótulo real, logo não existe acurácia)

1. **Score médio das anomalias ficou mais extremo** (−0,0325 → −0,035): os alertas que restaram estão mais separados do padrão da população.
2. **Perfil mediano por grupo:** quem **permaneceu** anômalo é claramente atípico — prefixo de e-mail de **22 caracteres** (vs. 12 da população e 14 dos removidos), **e-mail temporário** (mediana 1 vs. 0,5) e cadastro às **6h** (vs. 10h da população). Já os 8 removidos tinham perfil intermediário — comportamento próximo do normal, ou seja, **falsos positivos do baseline v1**.
3. **Registro claramente anômalo identificável a olho nu:** cliente **1790857083** (score_v2 = −0,072) — prefixo de e-mail de 21 caracteres (75% acima da mediana), e-mail temporário, cadastro à meia-noite (0h) em fim de semana.

## Leitura de negócio

A v2 prioriza a investigação: menos alertas, cada um mais fortemente associado a indícios de cadastro fraudulento ou de teste (e-mail temporário, prefixo gigante, horário atípico). Menos custo de triagem e maior chance de acerto por alerta aberto.

## Onde ver

* `13_evolucao_baseline_clientes` — v1, v2 e as 3 evidências · `14_documentacao_evolucao_baseline_clientes` — roteiro de apresentação.
* `15_baseline_anomalias_looker` — tabelas no SQL Server (esquema `squad2`): `ml_p2_baseline_anomalias_resumo` (2 linhas) · `ml_p2_baseline_anomalias_perfil` (21 linhas) · `ml_p2_baseline_anomalias_clientes` (363 linhas) + receita de 6 gráficos para o Looker Studio.

**Ressalva:** por ser não supervisionado, a evolução é evidenciada pela separação de score e pelo perfil dos grupos, não por uma métrica contra rótulos verdadeiros.
