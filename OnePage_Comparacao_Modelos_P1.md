# ONE-PAGE · Comparação de Modelos — P1 · Previsão de Vendas da Tarde
**Squad 2 · Empregadados · Dezembro/2026**
### SARIMAX (Modelo A · estatístico — Leandro e Kauan) × LightGBM com lags (Modelo B · machine learning — Eduardo e Aliedson)

| **WAPE pedidos (hora)** | **WAPE valor (hora)** | **Ambos superam o baseline** | **Mesma régua** |
| --- | --- | --- | --- |
| LightGBM **36,81%** × SARIMAX 44,18% | LightGBM **40,98%** × SARIMAX 50,11% | SARIMAX 44,18% vs. 68,76% do baseline | 90 tardes · 12h–17h · 03/06–31/08/2026 · 540 horas |

## Performance na mesma janela e com o mesmo corte de informação (até 11h do dia D)

| Métrica (540 horas) | SARIMAX · pedidos | LightGBM A · pedidos | SARIMAX · valor | LightGBM B · H3 |
| --- | --- | --- | --- | --- |
| MAE | 1,88 | **1,56** | R$ 1.678 | **R$ 1.373** |
| RMSE | 2,43 | **2,08** | R$ 2.191 | **R$ 1.849** |
| WAPE | 44,18% | **36,81%** | 50,11% | **40,98%** |
| R² | 0,620 | **0,721** | 0,622 | **0,731** |
| Viés | +0,37 | +0,31 | +R$ 432 | +R$ 244 |
| vs. baseline (IC 95%) | — | melhor (IC < 0) | — | melhor (IC < 0) |

Baseline oficial (mesma hora do dia anterior) na mesma janela: pedidos WAPE **68,76%** · valor **76,07%**.

## Features de entrada

| | SARIMAX (estatístico) | LightGBM (machine learning) |
| --- | --- | --- |
| Entradas | A própria série horária (pedidos/receita) + **exógenas: hora e dia da semana** (definidas na tarefa); sazonalidade diária 24h, ordem (1,1,1)(1,0,0,24) | **15 features documentadas**: histórico recente (mm 3h/6h/12h de pedidos e valor), movimento da manhã (pedidos, itens, unidades, SKUs distintos), financeiras (desconto da manhã), calendário (hora sin/cos, dia da semana cos, mês) |
| Contribuição das famílias (validação, LightGBM) | — | histórico 49,1% · financeiras 17,1% · calendário 16,6% · manhã 8,6% · mix de categorias 5,8% |

## A que tipo de dado cada técnica melhor se adequa

* **SARIMAX:** uma única série temporal contínua e regular, sazonalidade forte, poucas covariáveis — interpretação estatística direta e base para referência/validação cruzada.
* **LightGBM com lags:** tabelas com muitas covariáveis heterogêneas (contínuas, ordinais, cíclicas) e relações não lineares — ganha quando há informação exógena rica (movimento da manhã, descontos).

## Veredito

1. Na mesma régua (mesma janela de 540 horas, mesmo corte de informação às 11h), o **LightGBM teve melhor performance nos dois alvos** (pedidos e valor).
2. O **SARIMAX supera com folga o baseline oficial** — WAPE 44,18% × 68,76% (pedidos) e 50,11% × 76,07% (valor) — e serve de referência estatística interpretável e sanity-check do modelo principal.
3. Uso recomendado: **LightGBM como modelo principal de operação; SARIMAX como contraprova estatística**.
4. **Generalização confirmada** na segunda janela da dupla 4 (05/03–02/06/2026, outras 540 horas): WAPE 32,57% (pedidos) e 35,18% (valor) contra baseline 66,67% / 69,17% — o mesmo padrão de vitória se repete fora da janela principal.

**Ressalvas:** MAE/RMSE não são comparáveis entre alvos (unidades diferentes: pedidos × R$); o H3 do LightGBM é um indicador provisório de valor, não receita contábil; o SARIMAX foi avaliado em rolling forecast sem reajuste de parâmetros (treino fixo até 02/06/2026).

**Fontes:** conjunto geral `ml_p1_metricas_modelos` (execução f7cfff367765 — Eduardo Souza, notebook 14 v14.4.1, janela 03/06–31/08/2026); reavaliação do SARIMAX no notebook `16_comparacao_sarimax_lightgbm` (preparo da série idêntico ao notebook 12, baseline conferido dígito a dígito com o INS-04 registrado pela dupla 4).
