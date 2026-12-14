# Squad 2 · Leandro — Estágio Empregadados (Turma 2)

Pipeline de dados de e-commerce no **Databricks**, do arquivo bruto no **Azure Data Lake Gen2** até os KPIs no **SQL Server** e no **Looker Studio**, com dois problemas de machine learning: **detecção de anomalias em cadastros de clientes** e **previsão de vendas da tarde**.

**Branch:** `feat/squad2/kauan-leandro` · **Integrantes:** Leandro · **Squad 2 — Real Time for Business** · Dezembro/2026

---

## Sumário

1. [Visão geral da arquitetura](#1-visão-geral-da-arquitetura)
2. [Tecnologias](#2-tecnologias)
3. [Notebooks por etapa](#3-notebooks-por-etapa)
4. [Resultados de machine learning](#4-resultados-de-machine-learning)
5. [Como executar](#5-como-executar)
6. [Estrutura do repositório](#6-estrutura-do-repositório)

---

## 1. Visão geral da arquitetura

```text
 Azure Data Lake Gen2 (container raw, somente leitura)
                     │  arquivos Parquet
                     ▼
 ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
 │    Bronze    │──▶│    Silver    │──▶│     Gold     │
 │ dado bruto + │   │ limpeza +    │   │ KPIs e       │
 │ auditoria    │   │ regras de    │   │ insights     │
 │ (Delta)      │   │ qualidade    │   │ (Delta)      │
 └──────────────┘   └──────┬───────┘   └──────┬───────┘
                           │                  │
                           ▼                  ▼
                     Quarentena         SQL Server (squad2)
                  (linhas rejeitadas)          │
                                               ▼
                                         Looker Studio
                                          (dashboard)
```

- **Bronze:** ingestão incremental com log de controle por arquivo, colunas de auditoria (`bronze_source_file`, `bronze_ingested_at`) e partição por data e hora da ingestão.
- **Silver:** limpeza e regras de qualidade. Linhas que quebram uma regra vão para a **quarentena** com o motivo da rejeição, em vez de serem descartadas.
- **Gold:** KPIs de negócio recalculados por janela de tempo e gravados em Delta e no SQL Server, que alimenta o Looker Studio.
- **Machine learning:** modelos treinados sobre as tabelas Silver e Gold, com resultados gravados no SQL Server para o dashboard.

## 2. Tecnologias

| Tecnologia | Uso no projeto |
| --- | --- |
| Databricks (PySpark, Delta Lake) | Processamento e armazenamento das camadas Bronze, Silver e Gold |
| Azure Data Lake Storage Gen2 | Origem dos dados brutos (container `raw`) e destino das camadas |
| Service Principal (Microsoft Entra ID) | Autenticação no ADLS |
| SQL Server (JDBC) e Lakehouse Federation | Persistência dos KPIs e leitura pelo Databricks serverless |
| Looker Studio | Dashboard de KPIs e de anomalias |
| scikit-learn (Isolation Forest) | Detecção de anomalias em cadastros |
| statsmodels (SARIMAX) | Previsão de vendas por hora |
| SciPy | Testes estatísticos (Wilcoxon, Spearman, Mann-Whitney, Fisher) |

## 3. Notebooks por etapa

### Configuração e conexão

| Notebook | O que faz |
| --- | --- |
| `00_setup_config` | Carrega as credenciais do `.env` (ADLS e SQL Server) sem exibir os valores. É chamado via `%run` pelos demais. |
| `01_conexao_adls_gen2` | Conecta ao ADLS com Service Principal e lê os arquivos `ecommerce_clientes.parquet` do container `raw`. |
| `01_conexao_adls_gen2_documentacao` | Explica o notebook 01, passo a passo. |
| `02_data_load_sqlserver` | Grava os clientes na tabela `squad2.ecommerce_clientes` do SQL Server e confere a carga. |
| `02_data_load_sqlserver_documentacao` | Explica o notebook 02, passo a passo. |
| `03_analise_clientes` | Valida estrutura, volume e integridade da chave primária dos clientes. |
| `03_analise_clientes_documentacao` | Explica o notebook 03, passo a passo. |

### Pipeline medalhão

| Notebook | O que faz |
| --- | --- |
| `04_ingestao_bronze` | Ingestão incremental dos clientes na Bronze, com log de controle e monitoramento de novos arquivos. |
| `05_ingestao_silver` | Limpeza e regras de qualidade dos clientes (schema, e-mail único, datas válidas), com quarentena. |
| `05_documentacao_silver` | Documenta as tarefas da dupla na Silver (missões 02, 03, 04, 05 e 07): regras de qualidade e resultados para itens de pedido, produtos, categorias, rastreamento de entregas e endereços. |
| `06_ingestao_gold` | KPIs de clientes: novos cadastros em 10 min, cadastros por provedor de e-mail e tempo até a primeira compra. |
| `07_documentacao_gold_kpis_le` | Documenta os KPIs de pedidos: volume em 5 min, ticket médio por pagamento e taxa de cancelamento. |
| `07_insights_clientes` | Gera os insights de clientes, com severidade (`OK` ou `ALERTA`), para o Looker Studio. |
| `08_confirmacao_looker` | Consultas independentes para conferir cada insight exibido no dashboard. |
| `09_fonte_c_visao_geral` | Valida a fonte do gráfico de visão geral de clientes. |

### Machine learning

| Notebook | O que faz |
| --- | --- |
| `10_eda_series_temporais_pedidos` | Monta a série de pedidos e receita por hora a partir da Silver. |
| `11_baseline_vendas_tarde` | Baseline de previsão: mesma hora do dia anterior. |
| `12_modelo_sarimax_vendas_tarde` | Modelo A (SARIMAX) para prever pedidos e receita das 12h às 18h. |
| `13_evolucao_baseline_clientes` | Evolução do Isolation Forest de anomalias em cadastros (v1 → v2). |
| `14_documentacao_evolucao_baseline_clientes` | Guia de estudo e apresentação do notebook 13. |
| `15_baseline_anomalias_looker` | Grava os resultados v1 e v2 no SQL Server para o dashboard. |
| `16_comparacao_sarimax_lightgbm` | Compara o SARIMAX com o LightGBM da outra dupla, na mesma janela de avaliação. |
| `17_testes_estatisticos_anomalias` | Testes estatísticos da melhora v1 → v2, com correção de Holm. |
| `18_validacao_sintetica_anomalias` | Injeta anomalias sintéticas para medir precisão e recall com verdade conhecida. |

## 4. Resultados de machine learning

### P2 · Detecção de anomalias em cadastros (Isolation Forest)

| | v1 · Baseline | v2 · Evolução |
| --- | --- | --- |
| Features | 6 | 7 (adiciona `cadastro_madrugada`) |
| `n_estimators` | 100 | 300 |
| `contamination` | 0,05 | 0,03 |
| Anomalias | 19 (5,23% da base) | **11 (3,03%)** |
| Score médio das anomalias | −0,0325 | **−0,035** |

A v2 gerou menos alertas e mais precisos: as 11 anomalias são um subconjunto das 19 da v1 e nenhuma é nova. Nos testes estatísticos (notebook 17), 6 de 9 testes foram significativos após a correção de Holm, e todos os clientes anômalos da v2 usam e-mail temporário.

Detalhes em [`OnePage_Evolucao_Baseline_Anomalias.md`](OnePage_Evolucao_Baseline_Anomalias.md).

### P1 · Previsão de vendas da tarde (SARIMAX × LightGBM)

Avaliação em 540 horas (90 tardes, 03/06 a 31/08/2026), com informação disponível até as 11h do dia.

| Métrica | Baseline | SARIMAX (Kauan e Leandro) | LightGBM (Eduardo e Aliedson) |
| --- | --- | --- | --- |
| WAPE pedidos | 68,76% | 44,18% | **36,81%** |
| WAPE valor | 76,07% | 50,11% | **40,98%** |

Os dois modelos superam o baseline. A recomendação é usar o **LightGBM como modelo principal** e o **SARIMAX como contraprova estatística**.

Detalhes em [`OnePage_Comparacao_Modelos_P1.md`](OnePage_Comparacao_Modelos_P1.md). O roteiro da apresentação está em [`Receita_Slides_OnePages.md`](Receita_Slides_OnePages.md).

## 5. Como executar

1. Importe os notebooks no Databricks (Workspace → Import, ou Git folder apontando para esta branch).
2. Crie um arquivo `.env` na mesma pasta dos notebooks com as variáveis abaixo. **Nunca versione esse arquivo**: ele já está no `.gitignore`.

   ```text
   ADLS_CLIENT_ID=
   ADLS_TENANT_ID=
   ADLS_CLIENT_SECRET=
   SQL_HOST=
   SQL_DATABASE=
   SQL_USERNAME=
   SQL_PASSWORD=
   ```

3. Execute os notebooks na ordem numérica. Os notebooks `_documentacao` são só leitura e não precisam ser executados.

> **Dependência externa:** os notebooks 13, 15 e 18 leem a tabela `workspace.default.gold_features_clientes`, que é gerada por outra dupla do Squad 2. Ela precisa existir no workspace antes de rodar esses notebooks.

> **Atenção:** o notebook `01_conexao_adls_gen2` usa o Azure SDK, que não funciona no compute serverless. Use um cluster clássico para ele. No serverless, os dados de clientes são lidos via Lakehouse Federation (`sqlserver_catalog.squad2.ecommerce_clientes`).

## 6. Estrutura do repositório

```text
.
├── 00_setup_config.ipynb                  # credenciais (.env)
├── 01_* a 03_*                            # conexão, carga no SQL Server e validação
├── 04_* a 09_*                            # pipeline Bronze → Silver → Gold e insights
├── 10_* a 18_*                            # machine learning e testes estatísticos
├── OnePage_Comparacao_Modelos_P1.md       # one-page SARIMAX × LightGBM
├── OnePage_Evolucao_Baseline_Anomalias.md # one-page da evolução do Isolation Forest
├── Receita_Slides_OnePages.md             # roteiro da apresentação
├── .gitignore
└── README.md
```
