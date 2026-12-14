# Receita de Slides — Duas One-pages (P2 · Anomalias + P1 · Comparação de Modelos)
**Squad 2 · Empregadados · Dezembro/2026 · Leandro e Kauan**

Formato: **10 slides · 5–7 min** (Parte 1 = evolução do baseline, ~3 min; Parte 2 = comparação SARIMAX × LightGBM, ~3–4 min). Cada slide tem **uma mensagem única** — o resto vai na fala. Visuals prontos: dashboard do Looker Studio (alimentado pelas tabelas `ml_p2_baseline_anomalias_*`) e dashboard MercaData da dupla 4.

---

# PARTE 1 — Evolução do Baseline de Anomalias (one-page: `OnePage_Evolucao_Baseline_Anomalias.md`)

## Slide 1 · Capa
* **No slide:** título "Evolução do Baseline de Detecção de Anomalias — P2 · Clientes", squad, dupla, data.
* **Fala (10s):** "Vamos mostrar como evoluímos o baseline de anomalias de cadastro de clientes — e como provamos que a evolução melhorou o modelo."

## Slide 2 · Contexto em 1 linha
* **No slide:** "Isolation Forest não supervisionado · 363 clientes · features de e-mail e horário de cadastro".
* **Visual:** logo/ícone de alerta; nada de gráfico.
* **Fala (20s):** "Base de 363 clientes na Gold. É um modelo não supervisionado — não existe rótulo de 'fraude', então não existe acurácia. Isso importa para entender como provamos a melhora."
* 💡 Se houver gente nova no tema, use o mini-glossário do notebook 14 (seção 8) como slide reserva.

## Slide 3 · O que mudou (v1 → v2)
* **No slide:** a tabela v1 × v2 da one-page (features 6→7 com `cadastro_madrugada`, árvores 100→300, contaminação 5%→3%).
* **Fala (40s):** "Três mudanças deliberadas: uma feature nova que transforma 'cadastro de madrugada' em sinal explícito, três vezes mais árvores para estabilizar o score, e contaminação menor para concentrar o alerta."

## Slide 4 · O resultado em números (headline)
* **No slide:** os 4 números em cards grandes: **19 → 11 anomalias** · **5,23% → 3,03%** · **score −0,0325 → −0,035** · **0 anomalias novas**.
* **Visual:** 2 gráficos do Looker Studio — barras (19 vs 11) + scorecard do score médio.
* **Fala (30s):** "O volume caiu 42%, mas o ponto-chave é o zero: nenhuma anomalia nova. As 11 são subconjunto das 19 — a v2 não inventou alertas, ela refinou."

## Slide 5 · Como provamos a melhora (o coração)
* **No slide:** as 3 evidências em 3 colunas: ① score mais extremo; ② perfil mediano (prefixo 22 vs 12/14 · email temporário 1 vs 0,5 · cadastro 6h vs 10h); ③ cliente **1790857083**.
* **Visual:** barras do perfil por grupo + tabela top anomalias (Looker); destaque para o cliente 1790857083 (score −0,072, prefixo 21, email temporário, cadastro 0h em fim de semana).
* **Fala (50s):** "Sem rótulo, a prova é indireta: os alertas que sobraram estão mais separados da população, têm perfil claramente atípico, e existe um caso que qualquer pessoa concorda a olho nu. Os 8 que saíram eram falsos positivos — perfil intermediário."
* ⏱️ Este é o slide mais importante da Parte 1 — é exatamente o que a tarefa pede ("exemplos que façam mais sentido após a mudança").

## Slide 6 · Leitura de negócio (fecho Parte 1)
* **No slide:** uma frase: "Menos alertas, mais precisos — menos custo de triagem, mais acerto por alerta".
* **Fala (20s):** "Para o negócio: a v2 prioriza investigação — cada alerta aberto tem indícios fortes de cadastro fraudulento ou de teste."

---

# PARTE 2 — Comparação de Modelos P1 (one-page: `OnePage_Comparacao_Modelos_P1.md`)

## Slide 7 · A tarefa e a régua
* **No slide:** "Mesmo problema (previsão de vendas da tarde) · MESMA régua: 90 tardes, 12h–17h, 03/06–31/08/2026, 540 horas, informação limitada até 11h".
* **Fala (20s):** "Nós treinamos o Modelo A (SARIMAX, estatístico); a dupla 4 treinou o Modelo B (LightGBM com lags). O comparável é a régua — e ela foi definida pela nossa janela de teste."

## Slide 8 · A corrida na mesma régua
* **No slide:** a tabela de performance da one-page (MAE/RMSE/WAPE/R²/viés × SARIMAX e LightGBM nos 2 alvos) + linha do baseline.
* **Visual:** barras de WAPE: SARIMAX 44,2% × LightGBM 36,8% × baseline 68,8% (pedidos); SARIMAX 50,1% × LightGBM 41,0% × baseline 76,1% (valor). Print do dashboard MercaData da dupla 4 como backup/confirmação.
* **Fala (40s):** "Dois resultados: o LightGBM ganhou nos dois alvos na mesma régua — e o SARIMAX esmagou o baseline oficial, com redução de 36% no WAPE de pedidos e 34% no de valor."

## Slide 9 · Features e tipo de dado adequado
* **No slide:** tabela das features de entrada (SARIMAX: série + hora/dia da semana · LightGBM: 15 features com contribuição por família) + 1 linha por técnica sobre o tipo de dado adequado.
* **Fala (30s):** "SARIMAX brilha numa série única e sazonal, com interpretação estatística direta; LightGBM vence quando há muitas covariáveis ricas — histórico recente, movimento da manhã, descontos. Não é 'um é ruim': são ferramentas para dados diferentes."

## Slide 10 · Veredito e próximos passos
* **No slide:** ① LightGBM = modelo principal; ② SARIMAX = contraprova estatística; ③ generalização confirmada na 2ª janela (WAPE 32,6% / 35,2%); ④ ressalvas (H3 ≠ receita contábil, MAE entre alvos não comparável).
* **Fala (30s):** "Recomendação: LightGBM na operação, SARIMAX como sanity-check estatístico. O padrão se repetiu numa segunda janela fora da régua — não foi sorte. E as ressalvas ficam registradas."

---

# Checklist final

* [ ] Dashboard Looker Studio aberto em outra aba (6 gráficos do notebook 15) para o slide 4–5.
* [ ] Print do dashboard MercaData (dupla 4) para o slide 8.
* [ ] Slide reserva: glossário (notebook 14, seção 8) e "por que não existe acurácia" (seção 2).
* [ ] Slide reserva: cliente 1790857083 em detalhe (evidência 3 do notebook 13).
* [ ] Perguntas prováveis: "Por que contamination 3%?" (parâmetro de negócio, não aprendido) · "Por que WAPE e não acurácia?" (alvo contínuo, escala) · "H3 é receita?" (não, indicador provisório) · "Por que o LightGBM ganhou?" (mais informação de entrada, não linearidades).
* [ ] Tempo total alvo: 5–7 min (Parte 1 ~3 min · Parte 2 ~3–4 min).
