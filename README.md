# 🚀 Real-Time Ecommerce Analytics Pipeline

**Squad 2 · Dupla 3**

👥 **Eduardo Souza e Aliedson Silva**

*Programa de Estágio em Engenharia de Dados*

`Azure Data Lake Gen2` · `Databricks Serverless` · `PySpark` · `Delta Lake` · `Azure SQL Server` · `pandas` · `Machine Learning`

---

## 📑 Sumário

1. Visão geral
2. Contexto
3. Arquitetura
4. Tecnologias
5. Estrutura do Data Lake
6. Camadas Bronze, Silver e Gold
7. Notebooks
8. Qualidade dos dados
9. Segurança
10. Fluxo de execução
11. Machine Learning · EDA e engenharia de features (P1)
12. Resultado final

---

## 1. 🔭 Visão geral

Este projeto implementa um pipeline completo de Engenharia de Dados para o processamento de pedidos de um e-commerce em tempo real.

A solução utiliza uma arquitetura **Lakehouse**, que combina armazenamento, processamento distribuído e camadas analíticas para transformar dados brutos em informações confiáveis para o negócio.

**O pipeline realiza:**

- 📥 ingestão incremental de dados;
- 🗂️ armazenamento em camadas Bronze, Silver e Gold;
- ✅ validação de qualidade dos dados;
- 🧹 tratamento de inconsistências;
- 📊 geração de indicadores de negócio;
- 📡 monitoramento operacional;
- 🗄️ disponibilização dos dados no Azure SQL Server;
- 🤖 preparação dos dados para Machine Learning (EDA e engenharia de features do P1 · previsão de vendas da tarde).

---

## 2. 🎯 Contexto

O objetivo da solução é criar uma estrutura capaz de acompanhar o comportamento dos pedidos de um e-commerce, permitindo maior visibilidade operacional e suporte à tomada de decisão.

| Necessidade | Como o pipeline atende |
|---|---|
| Acompanhar novos pedidos continuamente | Ingestão incremental em ciclos de *polling* |
| Garantir a confiabilidade dos dados | Regras de qualidade e quarentena na Silver |
| Identificar problemas de qualidade | Motivo registrado em cada pedido reprovado |
| Disponibilizar métricas atualizadas | KPIs recalculados a cada ciclo na Gold |
| Gerar alertas de possíveis anomalias | Mural de alertas publicado na Gold |

---

## 3. 🏗️ Arquitetura

```text
                 RAW · micro-lotes
                         │
   ┌─────────── Azure Data Lake Gen2 · squad2 ───────────┐
   │                     ▼                               │
   │          ┌──────────────────────┐                   │
   │          │  BRONZE              │                   │
   │          │  dados brutos        │                   │
   │          │  auditoria           │                   │
   │          └──────────┬───────────┘                   │
   │             ┌───────┴────────┐                      │
   │             ▼                ▼                      │
   │   ┌──────────────────┐ ┌──────────────────┐         │
   │   │  SILVER          │ │  QUARENTENA      │         │
   │   │  tratamento      │ │  dados           │         │
   │   │  data quality    │ │  reprovados      │         │
   │   └────────┬─────────┘ └────────┬─────────┘         │
   │            │                    │ alertas           │
   │            └─────────┬──────────┘                   │
   │                      ▼                              │
   │          ┌──────────────────────┐                   │
   │          │  GOLD                │                   │
   │          │  KPIs                │                   │
   │          │  alertas             │                   │
   │          └──────────┬───────────┘                   │
   └─────────────────────┼───────────────────────────────┘
                         ▼
                 AZURE SQL SERVER
```

---

## 4. 🧰 Tecnologias

| Tecnologia | Utilização |
|---|---|
| **Azure Data Lake Storage Gen2** | Armazenamento dos dados |
| **Databricks Serverless** | Ambiente de processamento |
| **Apache Spark / PySpark** | Processamento distribuído |
| **Delta Lake** | Armazenamento das camadas analíticas |
| **Azure SQL Server** | Disponibilização dos indicadores |
| **Databricks Secret Scope** | Gerenciamento seguro das credenciais |
| **GitHub** | Versionamento do projeto |

---

## 5. 📂 Estrutura do Data Lake

```text
squad2/
├── bronze/
│   └── ecommerce_pedidos/
├── silver/
│   └── ecommerce_pedidos/
├── quarantine/
│   └── ecommerce_pedidos/
├── gold/
│   └── ecommerce_pedidos/
│       ├── <kpis e alertas>
│       ├── ml_features_itens_pedido    ← features por pedido (ML)
│       ├── ml_features_itens_hora      ← features por hora (ML)
│       └── ml_features_p1_dia          ← features e alvo do P1 por dia (ML)
└── metadata/
    └── ecommerce_pedidos/
```

---

## 6. 🧱 Camadas Bronze, Silver e Gold

| | 🥉 **Bronze** | 🥈 **Silver** | 🥇 **Gold** |
|---|---|---|---|
| **Objetivo** | Armazenar os dados recebidos da origem, mantendo o histórico original | Transformar dados brutos em dados confiáveis para consumo analítico | Gerar indicadores e informações estratégicas para o negócio |
| **Responsabilidades** | Identificar novos arquivos · ingestão incremental · informações de auditoria · gravação em Delta · controle de arquivos processados | Regras de qualidade · padronização de campos · tratamento de inconsistências · validação de tipos · quarentena de registros inválidos | Cálculo de KPIs · geração de alertas · consolidação de métricas · publicação no Azure SQL Server |
| **Características** | Não aplica transformação de negócio · preserva o dado original · garante rastreabilidade | Dados preparados para análise · maior confiabilidade · controle de qualidade aplicado | Camada de consumo do negócio |

### 📊 Indicadores gerados na Gold

| Indicador | Objetivo |
|---|---|
| 📦 Volume de pedidos (5 min, minuto a minuto; com o pipeline em dia, segue o relógio) | Monitoramento operacional |
| 💳 Ticket médio | Análise financeira |
| ❌ Taxa de cancelamento (qualquer janela de 30 min, deslizando a cada 5 min) | Identificação de problemas |
| 💰 Receita diária | Acompanhamento comercial |
| 🚨 Alertas | Detecção de anomalias |

---

## 7. 📓 Notebooks

| Notebook | Objetivo | Responsabilidades | Característica |
|---|---|---|---|
| ⚙️ `00_setup_config` | Preparar o ambiente do projeto | Configurar credenciais, caminhos do Data Lake, conexões e funções compartilhadas | Notebook base, utilizado pelos demais |
| 🗄️ `01_carga_sqlserver` | Realizar a carga inicial dos dados | Validar a conexão, carregar os dados e confirmar a gravação no banco | Cria o espelho inicial no SQL Server |
| 🔍 `02_eda_ecommerce` | Analisar os dados de origem | Avaliar schema, volume, qualidade e nulos, e gerar o contrato de dados | Primeira validação analítica antes do pipeline |
| 🥉 `03_ingestao_bronze` | Ingestão na camada Bronze | Ler micro-lotes, adicionar metadados e salvar em Delta Lake | Mantém os dados originais, sem transformação |
| 🥈 `04_ingestao_silver` | Tratamento dos dados | Aplicar regras de qualidade, padronizar e enviar inconsistências para a quarentena | Cria uma camada confiável para análise |
| 🥇 `05_ingestao_gold` | Gerar indicadores de negócio | Calcular KPIs, gerar alertas e publicar resultados | Responsável pela camada analítica |
| 🔁 `06_orquestrador` | Controlar a execução do pipeline | Executar Bronze → Silver → Gold e controlar ciclos, logs e erros | Automatiza o processamento completo |
| 🔎 `07_explorador_squad2` | Explorar e validar os dados | Consultar estruturas, tabelas e resultados das camadas | Somente leitura |
| ✔️ `08_verificacao_sqlserver` | Validar a integração com o SQL Server | Conferir tabelas, registros e dados publicados | Garante a comunicação entre Databricks e banco |
| ⏱️ `09_teste_tempo_real` | Validar o fluxo de ponta a ponta | Testar o processamento, a chegada de arquivos e a latência | Simula o cenário real de operação |
| 📈 `10_monitoramento_pipeline` | Monitorar a saúde do pipeline | Acompanhar erros, ciclos, latência e qualidade dos dados | Camada de observabilidade operacional |
| ✅ `11_validacao_camadas` | Validar a entrega camada por camada | Comparar Bronze × raw, Silver × Bronze e Gold × Silver pedido a pedido, recalcular os KPIs, conferir o SQL Server e mostrar a Gold em gráficos | Somente leitura; veredito por requisito do plano e da planilha |
| 🔍 `12_ml_eda_itens` | **ML · Tarefa 1 · Análise exploratória** | Fonte e cobertura do gerador, colunas, qualidade, ligações, fórmula do `valor_total`, distribuições, categorias, padrões manhã × tarde, adequação ao P1 e insights | Não grava dados; relatório em `docs/12_ml_eda_itens/` |
| 🧮 `13_ml_features_itens` | **ML · Tarefa 2 · Engenharia de features** | Cria e grava 3 tabelas de features na Gold, codifica as categóricas (0/1) e normaliza as numéricas nas tabelas `ml_modelo_*`, analisa os padrões, valida contra as tarefas e a planilha e gera o relatório completo | Rodar depois do `12`; relatório em `docs/13_ml_features_itens/` |
| 🧠 `12_setup_previsao_vendas` | **ML · Setup da trilha de previsão** | Prepara bibliotecas, ambiente Databricks Serverless, credenciais, sessão Spark, acesso ao ADLS e contratos compartilhados | Base de configuração da trilha complementar de Machine Learning |
| 📥 `13_ingestao_fontes` | **ML · Ingestão e auditoria das fontes** | Lê e padroniza fontes Batch e Silver de pedidos e itens; verifica contratos, volumes, chaves e relacionamentos | Leitura e auditoria; não altera as fontes originais |
| 🔎 `14_eda_qualidade` | **ML · Análise exploratória e qualidade** | Investiga estrutura, nulos, comportamento temporal, pedidos, itens, valores extremos e reconciliação financeira | Produz evidências para orientar a preparação dos dados e a modelagem |
| 🧩 `15_datasets` | **ML · Construção dos datasets** | Monta conjuntos cronológicos de treino, validação e teste para pedidos e receita; aplica aquecimento e auditoria contra vazamento | Não treina modelos nem usa o teste para seleção |
| 📊 `16_baselines` | **ML · Modelos iniciais e baseline** | Treina modelos LightGBM, compara com a referência da mesma hora do dia anterior e calcula MAE, WAPE e RMSE | Avaliação inicial separada por alvo |
| 🔬 `17_evolucao_backtesting` | **ML · Experimentos e robustez** | Diagnóstico de erros, experimentos controlados, backtesting em janelas temporais, congelamento da configuração e teste independente | Evita selecionar modelos com base no teste final |
| 📈 `18_publicacao_resultados_looker` | **ML · Publicação analítica** | Consolida previsões, métricas, comparações, desempenho horário, backtesting e insights em tabelas analíticas | Publicação no SQL Server mediante validações e autorização |
| 🛡️ `18A_auditoria_reconciliacao_mercadata` | **ML · Auditoria e reconciliação** | Verifica cadeia de custódia, hashes, contratos, períodos, integridade e compatibilidade das evidências publicadas | Auditoria majoritariamente somente leitura |
| 📦 `18B_exportacao_resultados_mercadata` | **ML · Exportação dos resultados** | Exporta os dez conjuntos analíticos em Parquet, valida schema, linhas e valores e gera manifesto com hashes | Exportação técnica não equivale à homologação de negócio |

---

## 8. ✅ Qualidade dos dados

O pipeline possui validações para garantir a confiabilidade dos dados:

| Validação | Camada |
|---|---|
| 📋 Existência das colunas obrigatórias | 🥉 Bronze |
| 🔢 Validação de tipos | 🥉 Bronze · 🥈 Silver |
| 💲 Valores financeiros válidos | 🥈 Silver |
| 📅 Datas consistentes | 🥈 Silver |
| 🏷️ Status permitidos | 🥈 Silver |
| 🔁 Controle de duplicidades | 🥉 Bronze · 🥈 Silver |
| 📐 Regras de negócio | 🥇 Gold |

> Registros que não passam nas validações vão para a **quarentena** com o motivo da reprovação; nenhum dado é descartado sem registro.

> 🏷️ **Status permitidos (regra 5):** `PROCESSANDO`, `PAGAMENTO APROVADO`, `CANCELADO`, `PENDENTE`, `AGUARDANDO`, `EM SEPARAÇÃO`, `ENVIADO` e `ENTREGUE`.
> `ERROR` é dado defeituoso e vai para a quarentena. A lista fica no `02_eda_ecommerce` (`STATUS_ESPERADOS`) e chega à Silver pelo contrato da EDA.

---

## 9. 🔐 Segurança

As credenciais da solução **não ficam armazenadas no código**. A autenticação utiliza o **Databricks Secret Scope**.

| Informação protegida |
|---|
| 🔑 Azure Client ID |
| 🔑 Tenant ID |
| 🔑 Client Secret |
| 🔑 Credenciais do SQL Server |

> **Por que Secret Scope, e não `.env`:** as orientações do estágio pedem variáveis de ambiente (`.env`). No Databricks Serverless,
> um `.env` precisaria existir como arquivo no workspace, ao lado do código. O Secret Scope `mercadata-ecommerce-pedidos` guarda as mesmas
> 7 chaves (`ADLS_CLIENT_ID`, `ADLS_TENANT_ID`, `ADLS_CLIENT_SECRET`, `SQL_HOST`, `SQL_DATABASE`, `SQL_USERNAME`, `SQL_PASSWORD`) fora de
> qualquer arquivo, com acesso controlado pelo Databricks, e o valor aparece como `[REDACTED]` se for impresso.
> Mesmo sem `.env` no projeto, o `.gitignore` mantém `.env`, `.env.*` e `*.env`, como pedem as orientações.

---

## 10. ▶️ Fluxo de execução

### 🆕 Primeira execução

| Passo | Notebook | O que faz |
|:---:|---|---|
| 1 | ⚙️ `00_setup_config` | Prepara e valida o ambiente |
| 2 | 🔍 `02_eda_ecommerce` | Analisa a origem e publica o contrato de dados |
| 3 | 🗄️ `01_carga_sqlserver` | Faz a carga inicial no SQL Server |
| 4 | 🥉 `03_ingestao_bronze` | Ingere os micro-lotes na Bronze |
| 5 | 🥈 `04_ingestao_silver` | Trata os dados e separa a quarentena |
| 6 | 🥇 `05_ingestao_gold` | Gera os indicadores e os alertas |
| 7 | 🔁 `06_orquestrador` | Passa a executar o pipeline em ciclos |

### 🔄 Execução contínua

```text
   ┌──────────────────┐
   │  06_orquestrador │◀─────────────────────────┐
   └────────┬─────────┘                          │
            ▼                                    │
         BRONZE ──▶ SILVER ──▶ GOLD ─────────────┘
                                   próximo ciclo
```

> ⏰ **Agendamento (Job a cada 15 min).** O `06_orquestrador` roda num Job do Databricks (Workflows → Jobs) a cada 15 minutos, com no máximo
> uma execução por vez: é o ritmo de atualização do dashboard. Cada execução roda Bronze, Silver e Gold no primeiro ciclo e continua enquanto
> chegam arquivos. A regra 6 depende disso: com o pipeline em dia e sem pedido novo, o placar dela anda com o relógio, e uma queda do
> e-commerce no pico (cerca de 15 minutos sem nenhum pedido) vira alerta uns 22 minutos depois do último pedido, desde que a Gold rode durante a queda.

> 🔒 **Uma execução por vez.**
> - O `06_orquestrador` cria uma trava em `metadata/`. Enquanto ela está ativa, `03`, `04` e `05` rodados à mão se recusam a processar.
> - A gravação da Bronze leva junto a versão da tabela que ela leu, e o Delta aceita só uma gravação a partir de cada versão. Assim, duas execuções simultâneas não duplicam micro-lotes.
> - Se mesmo assim um micro-lote aparecer duplicado, a Silver usa só a 1ª ingestão dele. O procedimento de reparo está no fim do `03_ingestao_bronze`.

### 🧪 Validação

| Notebook | Quando usar |
|---|---|
| 🔎 `07_explorador_squad2` | Para conferir os dados gravados nas camadas |
| ✔️ `08_verificacao_sqlserver` | Para conferir as tabelas publicadas no banco |
| ⏱️ `09_teste_tempo_real` | Antes e depois de uma janela de tempo real |
| 📈 `10_monitoramento_pipeline` | A qualquer momento, para ver a saúde do pipeline |
| ✅ `11_validacao_camadas` | Antes de abrir o PR e depois de cada janela de tempo real, com o orquestrador parado |

### 🔧 Quando a lista de status permitidos mudar

| Passo | O que fazer |
|:---:|---|
| 1 | Pausar o Job e conferir que o `06_orquestrador` não está rodando |
| 2 | Ajustar `STATUS_ESPERADOS` no `02_eda_ecommerce` e rodá-lo (publica o contrato novo) |
| 3 | Rodar o `05_ingestao_gold` e o `11_validacao_camadas`; reativar o Job |

> O que o `04_ingestao_silver` já mandou para a quarentena não volta sozinho: a Silver só lê micro-lotes novos da Bronze. Vale para os micro-lotes que chegarem depois da mudança.

---

## 11. 🤖 Machine Learning · Frentes complementares do estágio (P1)

A frente de Machine Learning é uma etapa complementar ao pipeline principal de Engenharia de Dados. Ela reaproveita dados e estruturas disponibilizados pelo ecossistema Lakehouse, mas possui objetivos, notebooks e critérios de avaliação próprios. A planilha `machine_learning_squad_2` define o problema P1 e a divisão entre as duplas:

| Item | Definição |
|---|---|
| **Problema** | P1 · Previsão de vendas do período da tarde: receita e nº de pedidos entre 12h e 18h, a partir do histórico e do movimento da manhã |
| **Base atribuída à dupla** | itens (`ecommerce_itens_pedido`), ligada a pedidos, produtos e categorias |
| **Modelo** | LightGBM com lags · Modelo B (machine learning), comparado ao SARIMAX da dupla Leandro e Kauan na mesma janela de teste |
| **Features pedidas** | lags de 1 a 24h, média móvel, hora, dia da semana e mix de categorias |
| **Métricas** | MAE, WAPE e RMSE contra o baseline "mesma hora do dia anterior" |

### 11.1 Preparação inicial de dados para ML

| Tarefa | Onde |
|---|---|
| **1 · Análise exploratória (EDA)** — entender se os dados estão adequados, conhecer a tabela e gerar insights para o modelo | `12_ml_eda_itens` |
| **2 · Engenharia de features** — preparar os dados para o modelo e criar colunas numéricas que ajudem a identificar padrões; transformar categóricas em numéricas e normalizar (orientação do orientador) | `13_ml_features_itens` |
| **Validação** — cada exigência das tarefas e da planilha, com status | `13_ml_features_itens` · seção 2.8 |

### Tabelas de features (Gold · `squad2/gold/ecommerce_pedidos/`)

| Tabela | Uma linha por | Principais colunas |
|---|---|---|
| `ml_features_itens_pedido` | pedido | nº de itens, SKUs, marcas e categorias, valor bruto e líquido, valor médio do item, desconto, preços, % vendido por peso, categoria e marca dominantes, mix, itens inválidos, cesta de SKUs |
| `ml_features_itens_hora` | data + hora (Brasília) | receita, pedidos, ticket, mix de categorias, lags de 1 a 24h, média móvel, hora, dia da semana |
| `ml_features_p1_dia` | dia | o que se sabe da manhã até 12h (features) e a receita e os pedidos da tarde (alvo) |

| `ml_modelo_itens_pedido` · `ml_modelo_itens_hora` · `ml_modelo_p1_dia` | as mesmas | **entrada do modelo**: categóricas em 0/1 (one-hot), numéricas padronizadas (média 0, desvio 1), alvos na escala real; média e desvio de cada coluna em `metadata/ecommerce_pedidos/ml_normalizacao_itens.json` |

**Regras:** `valor_total = Σ quantidade × (preço − desconto por unidade)` (o frete fica fora) · receita só de pedidos aprovados na Silver ·
itens inválidos são marcados, não apagados · hora sem micro-lote fica vazia (dado desconhecido), não zero.

### Relatórios da preparação inicial

Os notebooks `12_ml_eda_itens` e `13_ml_features_itens` representam a etapa inicial de exploração e engenharia de features descrita acima. Eles não devem ser confundidos com a sequência posterior de modelagem `12_setup_previsao_vendas` a `18B_exportacao_resultados_mercadata`, apesar de a numeração inicial dos nomes se sobrepor.

### Relatórios de cada execução

Os relatórios ficam só na pasta `docs/` (não aparecem nos notebooks). Cada etapa traz o que foi feito, o que obtivemos, a interpretação e o impacto no modelo:

```text
docs/
├── 12_ml_eda_itens/
│   ├── relatorio_MM-DD-AAAA_HH-MM-SS.md     EDA (texto e tabelas)
│   ├── relatorio_MM-DD-AAAA_HH-MM-SS.html   EDA com os gráficos
│   ├── indice.md                            todas as execuções
│   └── registro_eda.json                    resultados da EDA usados pelo 13
└── 13_ml_features_itens/
    ├── relatorio_MM-DD-AAAA_HH-MM-SS.md     relatório completo: EDA + features + validação + roteiro da apresentação
    ├── relatorio_MM-DD-AAAA_HH-MM-SS.html   o mesmo conteúdo com os gráficos
    └── indice.md                            todas as execuções
```

### Como rodar

| Passo | Notebook | O que faz |
|:---:|---|---|
| 1 | 🔍 `12_ml_eda_itens` | Tarefa 1 · EDA da base de itens; grava o relatório da EDA e o `registro_eda.json` |
| 2 | 🧮 `13_ml_features_itens` | Tarefa 2 · recalcula as features a partir de todo o raw, grava as 3 tabelas (overwrite), valida e gera o relatório completo |

> **Escopo desta documentação:** a preparação inicial de features é uma frente própria. A sequência posterior de notebooks `12_setup_previsao_vendas` a `18B_exportacao_resultados_mercadata` documenta a etapa de modelagem, avaliação, evolução, auditoria e publicação dos resultados de Machine Learning. Consulte a seção 11.2 para o fluxo completo dessa etapa.

### 11.2 Etapa de modelagem e avaliação — notebooks 12 a 18B

Esta sequência representa **outra etapa do estágio**, dedicada ao desenvolvimento e à avaliação do Modelo B de Machine Learning. Ela não substitui os notebooks `00_setup_config` a `11_validacao_camadas`, responsáveis pelo pipeline de Engenharia de Dados e streaming.

#### Enquadramento da atividade

| Item | Definição |
|---|---|
| Problema | P1 · Previsão de vendas do período da tarde |
| Objetivo de negócio | Prever receita e número de pedidos entre 12h e 18h a partir do histórico e do movimento observado pela manhã |
| Dupla responsável pelo Modelo B | Eduardo e Aliedson |
| Base indicada na distribuição | `itens` (`ecommerce_itens_pedido`) |
| Abordagem | Machine Learning com LightGBM e lags |
| Features previstas na atividade | Lags de 1 a 24h, média móvel, hora, dia da semana e mix de categorias |
| Métricas | MAE, WAPE e RMSE, comparadas ao baseline da mesma hora do dia anterior |
| Comparabilidade | Mesma janela de teste da dupla responsável pelo Modelo A |

A divisão oficial da atividade identifica **Leandro e Kauan** como responsáveis pelo Modelo A estatístico, baseado em SARIMAX, e **Eduardo e Aliedson** como responsáveis pelo Modelo B, baseado em LightGBM. A comparação entre as abordagens deve utilizar a mesma janela de teste.

#### Arquitetura lógica da etapa

```text
Fontes Batch + tabelas Silver
            │
            ▼
12_setup_previsao_vendas
            │
            ▼
13_ingestao_fontes
            │
            ▼
14_eda_qualidade
            │
            ▼
03_preparacao_features*
            │
            ▼
15_datasets
            │
            ▼
16_baselines
            │
            ▼
17_evolucao_backtesting
            │
            ▼
18_publicacao_resultados_looker
          ┌─┴─────────────┐
          ▼               ▼
18A_auditoria...   18B_exportacao...
                          │
                          ▼
                08_publicacao_gold*
```

`*` Os notebooks `03_preparacao_features` e `08_publicacao_gold_mercadata` são dependências mencionadas pelos notebooks fornecidos, mas seus arquivos não fazem parte do conjunto recebido para esta documentação.

#### Descrição técnica dos notebooks

| Notebook | Responsabilidade | Principais entregas e controles |
|---|---|---|
| `12_setup_previsao_vendas` | Configuração do ambiente da trilha | Bibliotecas, credenciais, sessão Spark, acesso ao ADLS, conexão SQL Server, parâmetros e contratos compartilhados |
| `13_ingestao_fontes` | Ingestão e padronização | DataFrames padronizados para pedidos e itens Batch/Silver, validação de contratos, chaves, volumes e relacionamentos |
| `14_eda_qualidade` | Análise exploratória e qualidade | Perfil das fontes, nulos, comportamento temporal, pedidos, itens, extremos e reconciliação financeira |
| `15_datasets` | Construção dos conjuntos de modelagem | Seis datasets: treino, validação e teste para pedidos e receita; divisão cronológica e auditoria de vazamento |
| `16_baselines` | Modelos iniciais | LightGBM para os alvos técnicos de pedidos e receita, baseline do dia anterior, métricas e análise de importância |
| `17_evolucao_backtesting` | Evolução e robustez | Diagnóstico de erros, experimentos controlados, backtesting, congelamento da configuração e avaliação independente |
| `18_publicacao_resultados_looker` | Camada analítica de resultados | Fatos, dimensões, comparações, desempenho horário, insights, consultas SQL e artefatos de apoio ao dashboard |
| `18A_auditoria_reconciliacao_mercadata` | Auditoria da publicação | Cadeia de custódia, hashes, integridade, contratos, períodos, rastreabilidade e compatibilidade dos resultados |
| `18B_exportacao_resultados_mercadata` | Exportação dos resultados | Dez conjuntos analíticos em Parquet, validação de schema/linhas/valores, SHA-256 e manifesto JSON |

> Os nomes atuais dos arquivos são os apresentados na tabela. Alguns títulos internos e identificadores de variáveis preservam a numeração histórica usada durante o desenvolvimento; isso não altera os nomes atuais dos arquivos.

#### Fontes e contratos de dados

| Fonte | Formato | Local lógico | Uso |
|---|---|---|---|
| `BATCH_PEDIDOS` | CSV | `raw/batch-data/ecommerce_pedidos.csv` | Histórico de pedidos |
| `BATCH_ITENS` | CSV | `raw/batch-data/ecommerce_itens_pedido.csv` | Itens, quantidades, preços e descontos |
| `SILVER_PEDIDOS` | Delta | `squad2/silver/ecommerce_pedidos` | Pedidos tratados |
| `SILVER_ITENS` | Delta | `squad2/grupo2/silver/ecommerce_itens_pedido` | Itens tratados |

A ingestão identifica separadamente as origens Batch e Silver, preserva a rastreabilidade e não altera os registros originais. A análise de qualidade investiga divergências sem presumir suas causas.

#### Datasets e prevenção de vazamento

O notebook `15_datasets` cria seis conjuntos independentes:

| Alvo | Treino | Validação | Teste |
|---|---|---|---|
| Pedidos (`pedidos_hora`) | `df_treino_pedidos` | `df_validacao_pedidos` | `df_teste_pedidos` |
| Receita (`receita_liquida_hora`) | `df_treino_receita` | `df_validacao_receita` | `df_teste_receita` |

Critérios documentados:

- período de aquecimento de 28 dias para formação de médias e lags;
- divisão cronológica de 70% treino, 15% validação e 15% teste;
- mesmas fronteiras temporais para os dois alvos;
- ausência de registro não é convertida em venda zero;
- eventual imputação é ajustada no treino e reaplicada aos demais conjuntos;
- teste independente não é utilizado na seleção de variáveis ou hiperparâmetros;
- auditoria interrompe a execução diante de sobreposição temporal ou evidência de vazamento.

#### Modelagem, baseline e métricas

O notebook `16_baselines` utiliza `LGBMRegressor`. Os notebooks avaliam os alvos técnicos de pedidos (`pedidos_hora`) e receita (`receita_liquida_hora`), com funções de perda compatíveis com cada alvo. Essa descrição técnica não altera a divisão oficial da planilha: a entrega atribuída a Eduardo e Aliedson é o **Modelo B — Machine Learning**; o SARIMAX é o Modelo A da outra dupla.

O baseline é a mesma hora do dia anterior:

- pedidos: `pedidos_lag_1d`;
- receita: `receita_lag_1d`.

Quando não existe observação para a hora equivalente no dia anterior, a previsão do baseline permanece ausente. A comparação é feita nas mesmas linhas para evitar vantagem artificial de cobertura.

| Métrica | Interpretação |
|---|---|
| MAE | Erro absoluto médio na unidade do alvo |
| WAPE | Soma dos erros absolutos dividida pela soma dos valores realizados |
| RMSE | Raiz do erro quadrático médio, com maior sensibilidade a erros grandes |

WAPE é uma medida de desvio proporcional, não uma porcentagem de acerto. A importância de features descreve contribuição para o modelo e não deve ser interpretada como causalidade.

#### Evolução, backtesting e teste independente

O notebook `17_evolucao_backtesting` conduz experimentos controlados, alterando grupos de features ou parâmetros de forma comparável. Também realiza backtesting com janelas temporais expansivas, compara candidatos com o baseline e registra a configuração escolhida.

Antes da avaliação final, a configuração é congelada com registro de features, parâmetros, número de árvores, semente, versão do LightGBM e hash de integridade. O teste independente documentado no notebook cobre **11/04/2026 a 31/08/2026** e deve ser aberto uma única vez, após a verificação do congelamento.

Resultados de treino, validação, backtesting e teste representam populações distintas e não devem ser agregados como se fossem uma única avaliação.

#### Publicação analítica e integração com Looker Studio

O notebook `18_publicacao_resultados_looker` organiza os resultados em dez conjuntos analíticos:

| Tabela | Conteúdo |
|---|---|
| `ft_previsoes_vendas` | Previsões, realizados e diferenças por período, data, hora, indicador e método |
| `ft_desempenho_modelos` | Métricas por período, indicador e método |
| `ft_comparacao_metodos` | Comparação pareada entre métodos |
| `ft_desempenho_horario` | Desempenho por hora e dia da semana |
| `ft_calendario_desempenho` | Classificação diária de desempenho |
| `ft_backtesting` | Resultados das janelas de backtesting |
| `ft_fatores_vendas` | Experimentos e importância por grupo de features |
| `ft_insights_comerciais` | Insights acompanhados de evidências e ressalvas |
| `dim_periodo_avaliacao` | Identificação e classificação dos períodos |
| `dim_metodo` | Identificação dos métodos e grupos de comparação |

A publicação ocorre no schema `squad2` do Azure SQL Server, condicionada às validações e à confirmação explícita. A rotina utiliza `id_execucao` para controle de idempotência e reconcilia os dados gravados.

O notebook também prepara dicionário de dados, consultas SQL, especificação de dashboard e prévias. A geração desses artefatos **não significa que o dashboard já esteja publicado no Looker Studio**; a construção e aprovação final são etapas externas.

#### Auditoria e exportação

**`18A_auditoria_reconciliacao_mercadata`**

Audita a execução original do notebook 18 por meio de evidências persistidas, hashes, contratos, períodos, integridade das tabelas, rastreabilidade e compatibilidade da publicação. Os estados por verificação incluem `OK`, `OK_COM_RESSALVA`, `PENDENTE` e `BLOQUEADO`. O registro do manifesto depende de confirmação explícita.

**`18B_exportacao_resultados_mercadata`**

Exporta os dez conjuntos analíticos para Parquet em área intermediária do Data Lake. Valida schema, colunas, tipos, chaves, nulos, contagem de linhas e valores; realiza conferência dos arquivos exportados e gera manifesto JSON com hashes.

A exportação não recalcula os resultados e não equivale à homologação de negócio. A etapa seguinte indicada é `08_publicacao_gold_mercadata`, cujo notebook não foi incluído no conjunto recebido.

#### Sequência recomendada de execução da etapa de Machine Learning

| Ordem | Notebook | Finalidade |
|:---:|---|---|
| 1 | `12_setup_previsao_vendas` | Validar ambiente, credenciais e conexões |
| 2 | `13_ingestao_fontes` | Ler e auditar as fontes |
| 3 | `14_eda_qualidade` | Investigar qualidade e reconciliação |
| 4 | `03_preparacao_features`* | Disponibilizar features aprovadas |
| 5 | `15_datasets` | Construir e auditar os datasets |
| 6 | `16_baselines` | Treinar e avaliar os modelos iniciais |
| 7 | `17_evolucao_backtesting` | Executar experimentos, backtesting e teste independente |
| 8 | `18_publicacao_resultados_looker` | Consolidar e, quando autorizado, publicar os resultados |
| 9 | `18A_auditoria_reconciliacao_mercadata` | Auditar as evidências da publicação |
| 10 | `18B_exportacao_resultados_mercadata` | Exportar os conjuntos analíticos validados |
| 11 | `08_publicacao_gold_mercadata`* | Consumir o staging e construir a Gold |

`*` Dependências mencionadas nos notebooks, mas não incluídas nos arquivos recebidos.

**Cuidados operacionais:** o notebook 18B depende dos objetos `PUBLICACAO_07` da sessão original e não reexecuta automaticamente a cadeia de modelagem e publicação. Se os objetos ou a identidade da execução não corresponderem à origem registrada, a exportação deve permanecer bloqueada. Não reexecute a publicação apenas para contornar esse controle.

---

---

## 12. 🏁 Resultado final

O trabalho da Squad 2 reúne duas frentes complementares: (1) o pipeline principal de Engenharia de Dados e streaming, que estrutura e disponibiliza dados confiáveis; e (2) a etapa de Machine Learning, que utiliza esses dados para construir, avaliar e publicar previsões de vendas. A primeira sustenta a infraestrutura analítica; a segunda acrescenta capacidade preditiva e inteligência de negócio.

O ecossistema integrado é capaz de:

- 📥 receber dados continuamente;
- 🧱 processar informações em camadas;
- ✅ garantir qualidade;
- 🧭 manter rastreabilidade;
- 📊 gerar indicadores;
- 🗄️ disponibilizar dados para análise;
- 🤖 preparar os dados para Machine Learning;
- 📈 desenvolver e avaliar previsões de vendas;
- 🔎 auditar e rastrear resultados analíticos;
- 📦 disponibilizar conjuntos validados para consumo downstream.

```text
                AZURE DATA LAKE GEN2
                         │
                         ▼
              DATABRICKS + PYSPARK
                         │
              ┌──────────┴──────────┐
              ▼                     ▼
       PIPELINE DE DADOS       ETAPA DE ML
       Bronze / Silver / Gold  Datasets / LightGBM
              │                     │
              ▼                     ▼
       KPIs e alertas          Previsões e métricas
              │                     │
              └──────────┬──────────┘
                         ▼
                  AZURE SQL SERVER
                         │
                         ▼
               CONSUMO ANALÍTICO
          Looker Studio / camada Gold
```
