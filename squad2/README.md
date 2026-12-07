# 🚀 Squad 2 — Real Time for Business (Esteira Unificada)
## Dupla 1 & Dupla 5 (Grupo 1 & Grupo 5 Integrados)

**Integrantes:** Zaiden Emiliano Segundo Seleme & Lucas Sousa Santos Oliveira  
**Branch Git Unificada (Fase 1, notebooks 00 a 06 desta pasta):** `feat/squad2-dupla1e5`  
**Branch da Fase 2 (ML, pasta `fase2_ml/`):** `feat/squad2-fase2-ml-zaiden` (ver a seção 7)  
**Liderança Técnica (Tech Lead):** Geovany Aparecido Duarte Câncio  
**Scrum Master:** Patrick Marangoni Neri da Silva  
**Product Owner:** Vinícius de Souza Silveira  

---

### 📌 1. Escopo e Governança
A **Squad 2 — Real Time for Business** é responsável pelo processamento distribuído em streaming/micro-lotes sobre o **Azure Data Lake Storage Gen2 (ADLS Gen2)** e o **Azure SQL Server**.

Esta branch unifica integralmente as 4 tabelas de tempo real, persistindo as Delta Tables diretamente na **raiz do contêiner `squad2`** (eliminando a segregação legada por subpastas `/grupo1/` e `/grupo5/`):
* `ecommerce_produtos` (Catálogo de Produtos)
* `ecommerce_categorias` (Taxonomia e Árvore de Categorias)
* `ecommerce_rastreamento_entregas` (Logística de Entregas)
* `ecommerce_enderecos` (Inteligência Geográfica de Clientes)

#### Matriz Oficial de Tabelas da Squad 2:
Volumetria medida em 16/10/2026 (Bronze → Silver).

| Tabela | Formato de Origem | Chave Primária (PK) | Chave Estrangeira (FK) | Volumetria & Schema Evolution |
| :--- | :--- | :--- | :--- | :--- |
| **`ecommerce_produtos`** | Parquet (`.parquet`) | `sku` | `id_categoria` | ~1,2 mi linhas na Bronze (cada micro-lote traz o catálogo) $\rightarrow$ **3.805 SKUs únicos** (Schema Evolution: coluna `preco_custo` a partir de 08/10/2026) |
| **`ecommerce_categorias`** | Parquet (`.parquet`) | `id_categoria` | `id_categoria_pai` | ~88 mil linhas na Bronze $\rightarrow$ **135 categorias únicas** (12 raízes) |
| **`ecommerce_rastreamento_entregas`** | Parquet (`.parquet`) | `id_rastreamento` | `id_pedido_ecommerce` | 4.979 linhas na Bronze $\rightarrow$ **2.904 eventos únicos** |
| **`ecommerce_enderecos`** | Parquet (`.parquet`) | `id_endereco` | `id_cliente` | 2.308 linhas na Bronze $\rightarrow$ **1.164 endereços únicos** (origem gera apenas SP, RJ, MG e ES) |

---

### 🏛️ 2. Arquitetura Medallion Ponta a Ponta (Raiz do Contêiner `squad2`)

```mermaid
flowchart TD
    subgraph RAW ["Landing Zone (Container raw)"]
        R1["ecommerce_produtos.parquet"]
        R2["ecommerce_categorias.parquet"]
        R3["ecommerce_rastreamento.parquet"]
        R4["ecommerce_enderecos.parquet"]
    end

    subgraph BRONZE ["Camada Bronze (Raiz de squad2: append-only)"]
        B1["squad2/bronze/ecommerce_produtos"]
        B2["squad2/bronze/ecommerce_categorias"]
        B3["squad2/bronze/ecommerce_rastreamento_entregas"]
        B4["squad2/bronze/ecommerce_enderecos"]
        B_CTRL["squad2/metadata/_ingestion_control_log"]
    end

    subgraph SILVER ["Camada Silver (Raiz de squad2: UPSERT / Idempotente)"]
        S1["squad2/silver/ecommerce_produtos"]
        S2["squad2/silver/ecommerce_categorias"]
        S3["squad2/silver/ecommerce_rastreamento_entregas"]
        S4["squad2/silver/ecommerce_enderecos"]
        Q["squad2/quarantine/* (Erros e Violações Técnicas)"]
        M1["squad2/metadata/_snapshot_categorias_raiz"]
        M2["squad2/metadata/_ocorrencias_enderecos_por_lote"]
    end

    subgraph GOLD ["Camada Gold (Raiz de squad2: Sincronização / Modo OVERWRITE)"]
        G1["squad2/gold/gold_dim_produtos"]
        G2["squad2/gold/gold_metricas_categorias"]
        G3["squad2/gold/gold_logistica_pedidos_rota"]
        G4["squad2/gold/gold_performance_transportadoras"]
        G5["squad2/gold/gold_distribuicao_geografica_clientes"]
        G6["squad2/gold/gold_alertas_operacionais"]
        G7["squad2/gold/gold_top3_transportadoras_lote"]
    end

    subgraph DESTINOS ["Destino Duplo (Dual Sink) - Sincronização / Modo OVERWRITE"]
        D_LAKE["ADLS Gen2 (Delta Lake ACID na raiz de squad2)"]
        D_SQL["Azure SQL Server (Schema squad2)"]
    end

    RAW --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    GOLD --> D_LAKE
    GOLD --> D_SQL
```

#### Estratégias de Persistência e Princípios de Engenharia:
* **Padronização na Raiz do Contêiner `squad2`:** Todas as camadas residem em `abfss://squad2@{storage_account}.dfs.core.windows.net/` sob pastas estruturais limpas (`/bronze/`, `/silver/`, `/quarantine/`, `/gold/`, `/metadata/`).
* **Bronze Imutável (Append-Only):** A Bronze é a fonte única da verdade, retendo 100% dos micro-lotes ingeridos sem qualquer perda histórica.
* **Padronização Temporal Estrita:** Sessão do Spark e timestamps configurados globalmente no fuso de Brasília (`America/Sao_Paulo` - UTC-3).
* **Camada Silver (Deduplicação & UPSERT):**
  * Utiliza deduplicação por chave primária de negócio (`sku`, `id_categoria`, `id_rastreamento`, `id_endereco`) e upsert atômico ACID via anti-join broadcast + `unionByName` + `overwrite`, eliminando duplicações e garantindo idempotência irrestrita.
* **Camada Gold (Destino Duplo em Sincronização / Modo OVERWRITE):**
  * Persistência em **modo `overwrite`** no **Destino Duplo** (Delta Lake e Azure SQL Server via `TRUNCATE + INSERT`).
  * **Mitigação Crítica de Inchaço de Dados:** Em pipelines de streaming/micro-batch, o append cego de dimensões e agregações causava o acúmulo de centenas de milhares de linhas duplicadas (ex: mais de 500.000 linhas repetidas para um catálogo de apenas 2.874 SKUs). A sincronização atômica garante que analistas de BI (Power BI / Looker) consultem números fidedignos e instantâneos, sem distorção métrica.

---

### 📁 3. Resumo da Esteira Medallion da Squad 2

A esteira da Squad 2 é orquestrada através de 7 notebooks modulares com execução sequencial e proteção defensiva de ponta a ponta:

```mermaid
flowchart TD
    RAW["Raw Container (real-time-data)"] -->|"01 / 04 Ingestão Incremental"| BRONZE["Bronze Layer (Delta Lake /squad2/bronze)"]
    BRONZE -->|"05 Limpeza & Regras de Data Quality"| QUARANTINE["Quarentena (Delta Lake /squad2/quarantine)"]
    BRONZE -->|"05 Upsert Atômico ACID"| SILVER["Silver Layer (Delta Lake /squad2/silver)"]
    SILVER -->|"06 Agregações & Data Marts"| GOLD_LAKE["Gold Layer (Delta Lake /squad2/gold)"]
    SILVER -->|"06 Dual-Sink (Sincronização / OVERWRITE)"| SQL_DB["Azure SQL Server (schema squad2)"]
```

#### Detalhamento Funcional dos 7 Notebooks:

1. **`00_setup_config.ipynb` (Setup & Conectividade):**
   * Configuração das credenciais seguras do Service Principal (Microsoft Entra ID) e banco relacional via `.env` dinâmico (`find_dotenv()`).
   * Configuração global do timezone `America/Sao_Paulo`.
   * Injeção de credenciais OAuth Spark FQDN (`adls_options`) e validação eager de portas de rede (ADLS Gen2 porta 443 e SQL Server porta 1433).
   * Mapeamento centralizado de todos os caminhos de dados (Bronze, Silver, Quarentena, Gold e controle de metadados).

2. **`01_extracao_distribuida_eda.ipynb` (Extração & EDA):**
   * Leitura resiliente de arquivos brutos via PyArrow, contornando limitações de tipos `TIMESTAMP_NANOS` e inteiros nulos no Databricks Serverless.
   * Validação de Schema Completo (Técnica 1) com bloqueio do pipeline caso colunas vitais estejam ausentes.
   * Análise Exploratória de Dados (EDA) unificada com estatísticas descritivas, cardinalidade e detecção de anomalias preliminares.

3. **`02_carga_sqlserver.ipynb` (Carga Relacional Inicial):**
   * Persistência inicial das 4 tabelas no catálogo `squad2` do Azure SQL Server.
   * **Proteção contra truncamento acidental:** se o lote bruto estiver vazio, a operação é abortada com segurança preservando o banco.
   * Persistência via conector nativo `format("sqlserver")`, sem Pandas nem `pyodbc`. Falhas de leitura do RAW interrompem a carga em vez de virar "0 registros".

4. **`03_auditoria_data_quality.ipynb` (Auditoria de Qualidade SQL):**
   * Auditoria de integridade relacional diretamente no banco via conector nativo `format("sqlserver")`.
   * Verificação de 100% de unicidade e zero nulos nas chaves primárias (`sku`, `id_categoria`, `id_rastreamento`, `id_endereco`).
   * Validação de integridade referencial entre produtos e categorias (zero órfãos).

5. **`04_bronze_ingestao_delta.ipynb` (Ingestão Incremental Bronze):**
   * Ingestão incremental append-only particionada por dia (`data_particao`) diretamente na raiz de `squad2/bronze/`.
   * **Validação de Schema Completo Parquet (Técnica 1):** bloqueio imediato com `ValueError` caso qualquer micro-lote chegue sem campos obrigatórios.
   * **Colunas opcionais ausentes** (ex.: `observacao`, `complemento`) entram como nulas tipadas, evitando que um único arquivo fora do padrão derrube a leitura da tabela.
   * **Falhas não são mascaradas:** só a ausência de arquivos no RAW é tolerada. Erros de autenticação, rede ou permissão interrompem o job nos dois grupos.
   * **Reconciliação do control log:** arquivos já gravados na Bronze mas sem registro no `_ingestion_control_log` (falha entre as duas gravações) são registrados antes da nova ingestão e não são reingeridos.
   * **Watermark de Arquivos Vazios no Control Log:** arquivos com 0 linhas são registrados no `_ingestion_control_log` com `quantidade_linhas = 0` e ignorados nas execuções seguintes. No Grupo 1, o RAW é listado uma única vez (SDK) e o Spark lê apenas os arquivos novos; os que não trazem linhas são os vazios.
   * **Janela de estabilidade:** arquivos do RAW modificados há menos de 5 minutos ficam para a próxima execução (upload possivelmente em andamento).
   * **Schema evolution no Grupo 5:** colunas novas da origem, fora do contrato, são preservadas na Bronze como texto (o Grupo 1 já as preserva via `mergeSchema`).
   * **Micro-lotes rejeitados:** no Grupo 5, um arquivo ilegível, sem colunas obrigatórias ou com tipagem incompatível; no Grupo 1, um arquivo ilegível como Parquet ou com coluna de tipo diferente do já gravado na Bronze (isolado lendo os arquivos um a um quando a leitura em lote falha ou diverge dos tipos da Bronze). O rejeitado é registrado no control log com `quantidade_linhas = -1` (status `REJECTED`) e não bloqueia os demais arquivos nem as outras tabelas. A ingestão termina com erro listando os rejeitados, uma única vez.
   * Metadados técnicos anexados: `bronze_source_file` e `bronze_ingested_at`.

6. **`05_silver_limpeza_tratamento.ipynb` (Curadoria Silver & Quarentena):**
   * Aplicação rigorosa das regras técnicas de Data Quality com sanitização prévia:
     * **Sanitização de CEP (Técnica 3):** remoção de caracteres não-numéricos (hífen, pontos), garantindo que CEPs válidos como `"14180-000"` se tornem `"14180000"` com 8 dígitos e não sejam reprovados por falso positivo.
     * **Normalização de Status de Rastreio (Técnica 2):** conversão para minúsculas e substituição de múltiplos espaços por sublinhado (`regexp_replace(lower(trim(col("status_entrega"))), r"\s+", "_")`).
     * **Tolerância de Clock Skew (Técnica 3):** janela de graça de 10 minutos para timestamps ligeiramente à frente do relógio do servidor (`dt_evento <= current_timestamp() + 10 MINUTES`).
     * **Integridade Referencial Cross-Squad (Técnica 5):** validação contra `silver/ecommerce_pedidos` (Dupla 3). Eventos cujo pedido ainda não está consolidado geram **alerta no log e são preservados**, não vão para a quarentena: a janela de streaming pode trazer o rastreio antes do pedido.
     * **Fuso horário de `dt_evento`:** o RAW traz horário de Brasília sem fuso. A Bronze preserva o valor como lido; a Silver converte com `to_utc_timestamp(dt_evento, "America/Sao_Paulo")`, alinhando o rastreamento à Silver de pedidos (SLA, KPI das últimas 2h e Técnica 3).
     * **Regras de endereço tolerantes a nulos:** `logradouro`, `estado` e `cep` nulos são reprovados explicitamente.
   * Registros reprovados são desviados para `squad2/quarantine/` com justificativa técnica rastreável.
   * **Watermark incremental explícito (`metadata/_watermark_silver`):** o lote seguinte começa após o maior `bronze_ingested_at` registrado para a tabela. O registro é gravado só depois do upsert; quarentena e ocorrências de endereço (**idempotentes**) são gravadas antes. Assim, uma falha em qualquer ponto nunca perde nem duplica registros, e o watermark não retrocede quando o saneamento remove registros da Silver. O lote tem limite superior fixado na leitura, então linhas gravadas na Bronze durante a execução ficam para a próxima.
   * **Upsert Atômico ACID:** deduplicação por chave de negócio mantendo a versão do micro-lote mais recente (`bronze_ingested_at` e, em caso de empate, `bronze_source_file`, cujos caminhos são cronológicos).
   * **Saneamento da Silver de endereços:** a cada execução, registros já gravados que violam as regras técnicas atuais (ex.: CEP nulo, barrado a partir de 16/10/2026) saem da Silver e vão para a quarentena, sem duplicar versões já registradas. Na origem, cerca de 69% das linhas de endereço chegam com CEP nulo; esse ponto foi reportado ao Tech Lead.
   * **Metadados para as regras de negócio da Gold:**
     * `primeiro_lote_arquivo` / `primeiro_lote_ingested_at` na Silver de produtos: lote em que cada SKU apareceu pela primeira vez (Negócio 4), calculado de forma incremental (SKUs existentes mantêm a linhagem da Silver; novos recebem o arquivo mais antigo do lote), com backfill automático a partir da Bronze apenas para SKUs sem linhagem.
     * `primeiro_lote_arquivo` / `primeiro_lote_ingested_at` na Silver de endereços: lote em que cada endereço apareceu pela primeira vez (Negócio 4 de endereços), preservado no upsert; endereços gravados antes da coluna existir usam o arquivo da versão já presente na Silver.
     * `metadata/_snapshot_categorias_raiz`: contagem de categorias raiz a cada execução (Negócio 2).
     * `metadata/_ocorrencias_enderecos_por_lote`: clientes com mais de 3 endereços distintos no mesmo micro-lote (Negócio 5).

7. **`06_gold_metricas_analiticas.ipynb` (Data Marts, Alertas & Destino Duplo):**
   * Construção de **7 Data Marts Analíticos** de alto valor para BI e governança em tempo real.
   * **Destino Duplo (Dual-Sink):** cada Data Mart é gravado em **modo `overwrite`** no Delta Lake e, em seguida, **lido de volta do Delta** para o Azure SQL Server (`TRUNCATE + INSERT`): as duas cópias são idênticas. Um horário único por execução (`agora()`) é usado em todas as colunas de data/hora da Gold. A escrita no SQL não é atômica: durante a carga a tabela pode aparecer vazia ou parcial.
   * **Resiliência Automática de Schema:** alinhamento das colunas com a DDL do SQL Server. Se as colunas mudarem (*schema drift*), a tabela é recriada; caso contrário, mantém `TRUNCATE + INSERT`.
   * **Alertas determinísticos:** `gold_alertas_operacionais` é recalculada do estado atual a cada execução e sobrescrita **mesmo vazia**, para que alertas resolvidos deixem de aparecer no dashboard.

---

### 🛡️ 4. Matriz Completa de Regras Técnicas, de Negócio e Governança

| Entidade | Regra | Tipo | Comportamento / Ação Implementada |
| :--- | :--- | :---: | :--- |
| `ecommerce_produtos` | $5 < \text{len}(sku) < 60$ e não-nulo | **Técnica 1** | Enviado para Quarentena com motivo documentado. |
| `ecommerce_produtos` | $0 < preco\_lista < 5000$ e não-nulo | **Técnica 2** | Enviado para Quarentena (preços fora de faixa operacional). |
| `ecommerce_produtos` | `is_ativo` booleano e não-nulo | **Técnica 3** | Enviado para Quarentena se nulo. |
| `ecommerce_produtos` | `preco_custo <= 0` (quando preenchido) | **Técnica 6** | Enviado para Quarentena com motivo técnico rastreável. |
| `ecommerce_produtos` | `preco_custo > preco_lista` | **Negócio 7** | **Alerta Operacional Alto** em `gold_alertas_operacionais` (Margem Negativa / Prejuízo). |
| `ecommerce_produtos` | $> 50$ novos SKUs no micro-lote | **Negócio 4** | **Alerta Operacional Médio** em `gold_alertas_operacionais`, calculado pela primeira aparição de cada SKU (`primeiro_lote_arquivo`). A carga inicial do catálogo é excluída. |
| `ecommerce_produtos` | `is_ativo == True` com `preco_lista <= 0` | **Negócio 5** | **Alerta Operacional Crítico** em `gold_alertas_operacionais`. Como a Técnica 2 barra esses registros, o alerta é lido da **quarentena** de produtos (último registro por SKU, ignorando SKUs já corrigidos na Silver). |
| `ecommerce_categorias` | `id_categoria` e `nome_categoria` obrigatórios | **Técnica 1** | Enviado para Quarentena se nulos ou vazios. |
| `ecommerce_categorias` | Alteração na contagem de categorias raiz | **Negócio 2** | **Alerta Operacional Alto** em `gold_alertas_operacionais`, comparando as duas últimas execuções registradas em `metadata/_snapshot_categorias_raiz` (raiz = `id_categoria_pai` nulo ou 0). |
| `ecommerce_rastreamento`| Schema Parquet completo (6 colunas vitais) | **Técnica 1** | Bloqueia pipeline com `ValueError` em Raw/Bronze e quarentena em Silver. |
| `ecommerce_rastreamento`| `status_entrega` no catálogo oficial (9 status) | **Técnica 2** | Normalizado com regex e enviado para Quarentena se inválido. |
| `ecommerce_rastreamento`| Data do evento não-futura (+10 min grace period)| **Técnica 3** | Tolerância a clock skew; além disso é enviado para Quarentena. |
| `ecommerce_rastreamento`| Histórico e granularidade de eventos preservados| **Técnica 4** | Deduplicação por `id_rastreamento` mantendo histórico de movimentações. |
| `ecommerce_rastreamento`| Integridade referencial com pedidos | **Técnica 5** | Broadcast join com `silver/ecommerce_pedidos` (Dupla 3). Eventos sem pedido consolidado geram alerta no log e são **preservados** na Silver. |
| `ecommerce_rastreamento`| Throughput última milha em tempo real | **Negócio 6** | Métrica `pedidos_em_rota_ultimas_2h` calculada no Data Mart 3: pedidos distintos (não eventos) que entraram em `saiu_para_entrega` nas últimas 2 horas. |
| `ecommerce_rastreamento`| SLA de Entrega $\le$ 7 dias (`dt_evento - dt_pedido`) | **Negócio 7** | Métricas `total_entregues_no_prazo`, `total_entregues_com_atraso` e `taxa_sla_entrega_pct` no Data Mart 3. |
| `ecommerce_rastreamento`| Evento `'entregue'` duplicado para o mesmo pedido | **Negócio 8** | **Alerta Operacional Alto** gravado em `gold_alertas_operacionais` (bug na integração da transportadora). |
| `ecommerce_rastreamento`| Top 3 transportadoras com mais eventos no micro-lote atual | **Negócio 9** | Data Mart 7 (`gold_top3_transportadoras_lote`): ranking por número de eventos no micro-lote mais recente da Silver, com participação percentual no lote. |
| `ecommerce_rastreamento`| Encomenda estagnada > 3 dias após `'coletado'` | **Negócio 10** | **Alerta Operacional Crítico** gravado em `gold_alertas_operacionais` (encomenda sumida / perda logística). |
| `ecommerce_enderecos` | `id_endereco`, `id_cliente` e `logradouro` preenchidos | **Técnica 1** | Enviado para Quarentena se nulos ou vazios. |
| `ecommerce_enderecos` | UF válida (pertencente às 27 UFs brasileiras) | **Técnica 2** | Sanitizado com `upper(trim())` e validado contra catálogo das 27 UFs; UF nula vai para Quarentena. |
| `ecommerce_enderecos` | CEP numérico com exatamente 8 dígitos | **Técnica 3** | Sanitização regex `[^0-9]` prévia; CEP nulo ou diferente de 8 dígitos vai para Quarentena. |
| `ecommerce_enderecos` | Distribuição geográfica de novos endereços em tempo real | **Negócio 4** | Data Mart 5: `novos_enderecos_lote_atual` e `pct_novos_enderecos_lote_atual` por UF, contando os endereços cujo primeiro micro-lote (`primeiro_lote_arquivo` da Silver) é o mais recente que trouxe endereço inédito; o estoque total por UF continua nas colunas `total_*`. |
| `ecommerce_enderecos` | $> 3$ endereços distintos por cliente no mesmo micro-lote | **Negócio 5** | **Alerta Operacional Alto** em `gold_alertas_operacionais`, a partir das ocorrências registradas pela Silver em `metadata/_ocorrencias_enderecos_por_lote` (violação do gerador / suspeita de fraude). |

---

### 📊 5. Data Marts Analíticos da Camada Gold (Modo Overwrite & Dual Sink)

1. **`gold_dim_produtos`:** Dimensão desnormalizada de produtos com hierarquia completa (categoria pai/filha), faixas mercadológicas de preço (Econômica, Padrão, Premium, Luxo), indicadores de rentabilidade unitária com base no custo de aquisição (`preco_custo`, `margem_bruta_unitaria`, `margem_lucro_pct`, `status_rentabilidade`) e flags de disponibilidade comercial.
2. **`gold_metricas_categorias`:** KPIs executivos por categoria e agregação raiz (volumetria ativo/inativo, taxa de disponibilidade percentual, ticket médio/mínimo/máximo e amplitude de preços).
3. **`gold_logistica_pedidos_rota`:** Throughput diário e funil logístico integrado:
   * Volumes por Status: `total_em_separacao`, `total_coletados`, `total_em_transito`, `total_em_rota`, `total_entregues`, `total_falhas`, `total_cancelados`, `total_outros_status`.
   * **Monitoramento Tempo Real (Negócio 6):** `pedidos_em_rota_ultimas_2h` (pedidos distintos, não eventos).
   * **Aferição de SLA de 7 dias (Negócio 7):** `total_entregues_no_prazo`, `total_entregues_com_atraso` e `taxa_sla_entrega_pct`.
   * `taxa_sucesso_pct` geral das entregas.
4. **`gold_performance_transportadoras`:** Scorecard operacional de transportadoras (`id_transportadora` e `nome_transportadora`) com volume movimentado, total de pedidos atendidos, entregas concluídas, falhas e ranking diário (`ranking_volume_dia` com `dense_rank()`).
5. **`gold_distribuicao_geografica_clientes`:** Inteligência geográfica com total de endereços, clientes únicos, endereços principais e taxa de penetração de mercado por UF, mais a distribuição dos endereços novos do micro-lote atual (`novos_enderecos_lote_atual`, `pct_novos_enderecos_lote_atual`, `lote_janela_novos`), atendendo ao Negócio 4 de endereços.
6. **`gold_alertas_operacionais`:** Tabela analítica de observabilidade contínua para áreas de negócio, prevenção a fraudes e monitoramento de anomalias em tempo real:
   * **Schema Oficial:** `data_alerta`, `dominio`, `regra_negocio`, `chave_entidade`, `valor_detectado`, `severidade`, `gold_processed_at`.
   * **Severidades:** `CRÍTICA`, `ALTA`, `MÉDIA`.
   * Consolida disparos automáticos das regras: Endereços Negócio 5, Produtos Negócio 4, 5 e 7, Categorias Negócio 2, Rastreamento Negócio 8 e 10.
   * Representa o **estado atual**: é recalculada a cada execução e sobrescrita mesmo vazia. A coluna `dominio` permite separar os alertas por página no dashboard.
7. **`gold_top3_transportadoras_lote`:** Top 3 transportadoras com mais eventos no micro-lote atual (Negócio 9): `lote_janela` (`AAAA/MM/DD/HHMMSS`), `posicao`, `id_transportadora`, `nome_transportadora`, `volume_eventos_lote` e `participacao_lote_pct`. O micro-lote atual é o mais recente com eventos válidos na Silver.

---

### ⚙️ 6. Resiliência e Soluções Técnicas para Databricks Serverless

* **Leitor Resiliente Parquet:** Contorna incompatibilidades de inferência com `TIMESTAMP_NANOS` e mismatch `INT32 Null` no Databricks Serverless através de conversão PyArrow direta.
* **Injeção OAuth FQDN:** Configuração das credenciais do Service Principal diretamente via `.options(**adls_options)` em cada chamada Spark, respeitando o isolamento do Unity Catalog / Serverless.
* **Zero RDD & Zero Global Temp Views:** 100% do pipeline opera sobre DataFrames nativos e Catalyst Optimizer.
* **Gestão Idempotente de Micro-Lotes Vazios:** O `_ingestion_control_log` na Bronze rastreia arquivos sem registros (`quantidade_linhas = 0`), prevenindo releituras em loop.
* **Upsert Atômico ACID na Silver:** Elimina a necessidade de APIs sujeitas a restrições de cluster, realizando o upsert por anti-join broadcast + `unionByName` + `overwrite` atômico.
* **Dual Sink com Resiliência de Schema na Gold:** Sincronização em modo `overwrite` no Delta Lake e no Azure SQL Server (`TRUNCATE + INSERT`), com projeção exata das colunas e recriação da tabela relacional apenas em caso de *schema drift*.

---

### 🤖 7. Fase 2 — ML em Streaming · P2 · Recomendação no carrinho (`fase2_ml/`)

**Responsável:** Zaiden Emiliano Segundo Seleme · **Branch:** `feat/squad2-fase2-ml-zaiden`

**Objetivo:** a partir dos itens que já estão no carrinho, sugerir os 5 produtos com mais chance de completar a compra (top-5).

**Modelos:**

* **Item2Vec**, embeddings de produto (Word2Vec com a cesta como frase): Zaiden;
* **FP-Growth**, regras de associação: começou com o Lucas Sousa, assumido pelo Zaiden depois da saída dele. O resultado do Lucas é o **baseline oficial**.

#### Ordem de execução

Os notebooks rodam no Databricks (serverless), lendo e gravando Delta no ADLS (`fase2_ml/gold/`). A numeração vem do planejamento original: o 08 roda antes do 07 e o 04 roda por último.

| Ordem | Notebook | O que faz | Lê | Grava |
|---|---|---|---|---|
| 1 | `01_eda_cestas` | EDA das cestas | Silver `grupo2/.../ecommerce_itens_pedido` (e quarentena), `ecommerce_produtos`, `ecommerce_categorias` | — |
| 2 | `02_features_cestas` | Cestas, vocabulário, split temporal (últimas 20% das cestas para teste) e hold-out com 1 item removido | Silver | `item2vec_skus`, `item2vec_cestas_treino`, `item2vec_holdout` |
| 3 | `03_baseline_item2vec` | Item2Vec v1 e o baseline dos mais vendidos | 02 | `item2vec_vetores` (v1), `item2vec_recomendacoes_holdout`, `item2vec_avaliacao` |
| 4 | `05_comparacao_fpgrowth_item2vec` | FP-Growth (v2 do Lucas e calibrado, em `mlxtend`) × Item2Vec no mesmo hold-out | 02 | `p2_comparacao_avaliacao`, `p2_comparacao_recomendacoes` |
| 5 | `06_evolucao_item2vec` | Item2Vec v1 → v2 (busca na validação dentro do treino) | 02 | `item2vec_vetores` (**v2**), recomendações e avaliação da v2 |
| 6 | `08_evolucao_fpgrowth` | FP-Growth no mesmo processo: v1 do Lucas reproduzida, v3 e híbrido com o Item2Vec | 02, 05, 06 | `fpgrowth_regras` (v3), `fpgrowth_recomendacoes_holdout`, `fpgrowth_avaliacao` |
| 7 | `07_resultados_looker_item2vec` | Tabela única da comparação, missões de compra e testes estatísticos para o Looker | 02, 03, 05, 06, 08 | `ml_p2_*` (Delta e Azure SQL Server, schema `squad2`) |
| 8 | `04_inferencia_streaming` | Structured Streaming (`availableNow`): carrinho de cada pedido → top-5 (Item2Vec v2 com FP-Growth v3 de fallback) | Silver de itens (stream), catálogo, 02, 06, 08 | `p2_recomendacoes_streaming` + checkpoint em `fase2_ml/checkpoints/` |

> Rodar o 03 de novo depois do 06 regrava `item2vec_vetores` com a v1. Os notebooks 04 e 08 conferem a versão e param com erro.

#### Resultados no hold-out (336 cestas, Hit@5 = o item removido está entre as 5 sugestões)

| Abordagem | Hit@5 | Cobertura do catálogo | Fonte |
|---|---|---|---|
| Mais vendidos (sem modelo) | 1,49% | 0,18% | notebook 03 |
| FP-Growth v1 do Lucas (**baseline oficial**) | 3,27% (11/336) | 9,22% | `run_pipeline_ml` do Lucas (13/11/2026) |
| FP-Growth calibrado | 5,95% | 11,64% | notebook 05 |
| Item2Vec v1 | 4,17% | 17,84% | notebook 03 |
| **Item2Vec v2** | **6,55%** | 18,69% | notebook 06 |
| FP-Growth v3 | 2,98% (a confirmar no Databricks) | 10,72% | notebook 08 (execução local) |
| Híbrido Item2Vec v2 → FP-Growth v3 | 6,25% (a confirmar no Databricks) | 18,16% | notebook 08 (execução local) |

O Item2Vec v2 e o FP-Growth calibrado empatam estatisticamente (McNemar p = 0,69). Quase todo acerto vem das 20 cestas de teste que repetem uma cesta do treino. Detalhes e leitura no fim de cada notebook e no one page (`one_page_comparacao_p2.html`).

#### Decisões técnicas

* **FP-Growth em `mlxtend`, não em `pyspark.ml.fpm`:** o serverless não suporta o `FPGrowthModel` (cache de modelos de 1 GB por sessão, 100 MB por modelo). O piso usado pelo FP-Growth calibrado equivale a um `min_support` ≈ 0,0016, faixa que já estourou esse cache nos testes do Lucas. O treino roda no driver; as regras vão para a tabela `fpgrowth_regras`, que o streaming aplica.
* **Streaming no Free Edition:** só `Trigger.AvailableNow`; escrita idempotente por micro-lote (`txnAppId` + `txnVersion`); o modelo vai para o `foreachBatch` pelo fechamento de uma função fábrica (Spark Connect).
* **Material do Lucas:** os notebooks originais ficam na pasta `Lucas/`, fora do Git (`.gitignore`), só como referência.
