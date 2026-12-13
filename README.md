# 📰 E-Commerce Sales Lakehouse Analytics & Medallion Architecture

> Pipeline completo de Engenharia de Dados para extração, limpeza, modelagem dimensional e consolidação analítica de vendas de e-commerce utilizando a Arquitetura Medallion no Databricks (Delta Lake, PySpark, DLT e Workflows).

---

# 📖 Introdução

Atualmente, milhares de transações e interações de clientes são geradas continuamente por plataformas de e-commerce, tornando essencial centralizar, padronizar e disponibilizar esses dados para inteligência de negócios e tomada de decisão.

A grande maioria das APIs de e-commerce retorna respostas em documentos JSON complexos e aninhados (com listas de produtos dentro de carrinhos, objetos de localização em usuários, etc.), o que dificulta o consumo direto por dashboards ou consultas analíticas performáticas.

Este projeto resolve esse problema construindo uma arquitetura moderna de **Data Lakehouse** no Databricks. O fluxo transforma dados brutos de chamadas de API em um Lakehouse organizado sob a **Arquitetura Medallion (Bronze, Silver e Gold)**, garantindo integridade ACID, escalabilidade e visões analíticas otimizadas para BI.

---

# 🎯 Problema de Negócio

APIs de plataformas de e-commerce (como a DummyJSON) fornecem informações detalhadas de vendas, usuários e produtos, porém em formatos estruturados hierarquicamente (JSON aninhado).

Esse formato apresenta diversos desafios em ambientes de produção:

* Objetos e arrays aninhados (ex: array de produtos dentro de cada carrinho)
* Falta de padronização nos tipos de dados
* Baixa performance para consultas analíticas diretas em dados brutos
* Dificuldade de cruzamento relacional entre entidades (Fatos e Dimensões)
* Risco de ineficiência no processamento de cargas diárias
* Dificuldade de integração direta com ferramentas de BI sem pré-processamento

O objetivo deste projeto é estruturar um pipeline automatizado que ingere, limpa, desaninha e modela esses dados em um modelo analítico consolidado e performático.

---

# 🚀 Objetivos

O projeto foi desenvolvido para demonstrar um pipeline end-to-end de Engenharia de Dados utilizando as melhores práticas do ecossistema Databricks e Delta Lake.

Entre os principais objetivos estão:

* Automatizar a ingestão de dados de vendas, clientes e produtos via API REST
* Armazenar o dado bruto em formato Delta Lake na camada Bronze
* Construir a camada Silver aplicando limpeza, tipagem e desaninamento (`explode`) via PySpark e Delta Live Tables (DLT)
* Modelar um esquema dimensional completo (Fatos e Dimensões)
* Consolidar os dados na camada Gold através de visões prontas para inteligência de negócio
* Orquestrar todas as etapas de forma dependente e automática via Databricks Workflows (Jobs)
* Garantir a conformidade dos dados com validações dinâmicas via **Pydantic**
* Garantir a qualidade do código com **Testes Unitários e Mocks (Pytest)** integrados
* Automatizar linting, formatação e testes usando integração contínua (CI) com **GitHub Actions**

---

# 🏗 Arquitetura

```text
                 API REST (DummyJSON)
                          │
                          ▼
              Python Ingestion (Requests)
                          │
                          ▼
            sales_api.bronze (Delta Lake)
                          │
                          ▼
              Databricks Workflows (Job)
                          │
                          ▼
               Delta Live Tables (DLT)
                          │
                          ▼
         sales_api.silver (Entidades Limpas)
        (users, products, sales, sales_items)
                          │
                          ▼
               sales_api.gold (Star Schema)
       (dim_users, dim_products, fact_sales, fact_sales_items)
                          │
                          ▼
               sales_api.gold (vw_sales_details)
                          │
                          ▼
               Consumo Analítico (Dashboards & Genie Agents)

```
## Ilustração da Arquitetura
<img width="1672" height="941" alt="ChatGPT Image 20 de ago  de 2026, 12_11_48" src="https://github.com/user-attachments/assets/c2023e2b-9a6c-4173-84fd-885297bb2e21" />

---

# ⚙ Tecnologias Utilizadas

### Linguagens

* Python
* PySpark
* SQL

### Plataforma & Lakehouse

* Databricks
* Delta Lake
* Unity Catalog

### Processamento & Orquestração

* Delta Live Tables (DLT)
* Databricks Workflows (Jobs)

### Bibliotecas Python

* Requests (Ingestão de APIs)
* PySpark SQL (`functions`, `types`)
* Pydantic (Validação e Schemas de Dados)
* Pytest e requests-mock (Testes Unitários e Simulações)

### Infraestrutura, CI/CD e Ferramentas

* uv (Gerenciador de Dependências ultrarrápido)
* Ruff (Linter e Formatador)
* GitHub Actions (Pipeline de Integração Contínua)
* Variáveis de Ambiente (`.env` e `config.py`)

---

# 📂 Estrutura do Projeto

```text
databricks-sales-lakehouse/
│
├── README.md
│
└── src/
    ├── bronze/
    │   ├── ingest_api_bronze.py
    │   └── schemas.py (Modelos de Validação Pydantic)
    │
    ├── silver/
    │   ├── 01_silver_sales_items.py
    │   ├── 02_silver_sales.py
    │   ├── 03_silver_users.py
    │   └── 04_silver_products.py
    │
    └── gold/
        ├── 01_gold_dim_users.py
        ├── 02_gold_dim_products.py
        ├── 03_gold_fact_sales.py
        ├── 04_gold_fact_sales_items.py
        └── 05_gold_vw_sales_details.py

├── resources/
│   ├── api_to_lakehouse.job.yml
│   └── bronze_to_silver.pipeline.yml

├── databricks.yml (Databricks Asset Bundle)

├── tests/
│   ├── conftest.py (Fixtures PySpark e Mocks)
│   ├── test_ingest_api_bronze.py
│   ├── test_silver.py
│   └── test_gold.py
│
├── .github/workflows/
│   └── ci.yml (Pipeline do GitHub Actions)
│
├── pyproject.toml (Configuração uv/ruff/pytest)
└── src/config.py (Gerenciamento de Variáveis de Ambiente)
```

---

# 📊 Modelagem Lakehouse (Medallion)

O projeto é estruturado seguindo as 3 camadas da Arquitetura Medallion em formato Delta:

## Camada Bronze (Raw)

Tabelas com os dados brutos exatamente como recebidos da API:

* `sales_api.bronze.carts`
* `sales_api.bronze.users`
* `sales_api.bronze.products`

## Camada Silver (Trusted)

Tabelas tratadas, padronizadas e tipadas por entidade de origem (via DLT):

* `sales_api.silver.users`
* `sales_api.silver.products`
* `sales_api.silver.sales`
* `sales_api.silver.sales_items`

## Camada Gold (Refined)

Modelo dimensional (**Star Schema**) para ferramentas de BI e visão analítica consolidada (**OBT**) para consumo direto e IA:

* **Dimensões:**
  * `sales_api.gold.dim_users`
  * `sales_api.gold.dim_products`
* **Fatos:**
  * `sales_api.gold.fact_sales`
  * `sales_api.gold.fact_sales_items`
* **Visão Consolidada (OBT):**
  * `sales_api.gold.vw_sales_details`

---

# 🔄 Pipeline

## 1. Ingestão (Bronze)

Um script Python consome os endpoints da API (`/carts`, `/users`, `/products`).

Os registros recuperados são convertidos em DataFrames e salvos como tabelas Delta na camada `sales_api.bronze` utilizando modo de sobregravação controlada e gerenciamento de schema (`overwriteSchema`).

Nenhuma transformação de regra de negócio é feita nesta etapa.

---

## 2. Limpeza e Padronização (Silver)

O processamento da camada Silver realiza:

* desaninhamento de arrays de produtos via função `explode()`
* seleção e padronização dos atributos de clientes, produtos e vendas por entidade
* conversão e arredondamento de tipos numéricos (preço, descontos, métricas)
* geração de chaves primárias/surrogadas com `monotonically_increasing_id()`
* declaração e execução via PySpark e **Delta Live Tables (DLT)**

O processamento da camada Silver é executado via **Delta Live Tables (DLT)** e PySpark para desaninhar arrays, limpar schemas e disponibilizar as entidades padronizadas (`users`, `products`, `sales`, `sales_items`).

<img width="1654" height="836" alt="Captura de tela 2026-08-20 122646" src="https://github.com/user-attachments/assets/343edde1-3416-40b5-bb12-dc4cbc034790" />

---

## 3. Modelagem Dimensional e Consolidação Analítica (Gold)

A camada Gold estrutura os dados da Silver em um **Star Schema** (`dim_users`, `dim_products`, `fact_sales`, `fact_sales_items`) e consolida uma visão denormalizada (`vw_sales_details`) otimizada para performance analítica e IA.

A view `sales_api.gold.vw_sales_details` realiza o cruzamento de:

* dados da transação/venda
* atributos demográficos do cliente (nome completo, idade, gênero, cidade, estado, país)
* atributos detalhados do produto (nome, categoria, marca, avaliação)
* métricas financeiras por item (preço unitário, quantidade, total e total com desconto)

---

# ⚙ Orquestração com Databricks Workflows

O pipeline completo é gerenciado por um Job no **Databricks Workflows** (definido também via DABs em `resources/api_to_lakehouse.job.yml`):

1. **Bronze Ingestion (`api_to_bronze`):** Executa o notebook de consumo da API em Python e grava os dados brutos Delta.
2. **Silver DLT Pipeline (`bronze_to_silver`):** Dispara a atualização declarativa do pipeline Delta Live Tables para atualização das entidades padronizadas na Silver. *(Depende da etapa 1)*
3. **Gold Star Schema (`gold_dim_users`, `gold_dim_products`, `gold_fact_sales`, `gold_fact_sales_items`):** Constrói em paralelo as tabelas Fato e Dimensão no Unity Catalog. *(Depende da etapa 2)*
4. **Gold OBT (`gold_vw_sales_details`):** Consolida os joins do Star Schema e publica a tabela analítica `vw_sales_details` no Unity Catalog. *(Depende das tabelas Gold)*

<img width="1627" height="837" alt="Captura de tela 2026-08-20 122602" src="https://github.com/user-attachments/assets/b8c73b5a-7570-4185-95a2-1feb4c42f611" />

---

# 📊 Consumo Analítico: IA e Dashboards (Databricks)

Na etapa final do pipeline, a camada Gold (`sales_api.gold.vw_sales_details`) serve como fonte única e governada no Unity Catalog para duas frentes complementares de consumo: **Inteligência Artificial conversacional** e **Dashboards interativos**.

## 🤖 1. Inteligência Artificial (Databricks Genie Agents)

Com o agente conversacional conectado à camada Gold, usuários de negócio podem explorar os indicadores de vendas, clientes e produtos utilizando **linguagem natural** (Text-to-SQL), sem depender de consultas SQL manuais:

* **Perguntas em linguagem natural:** O usuário envia perguntas diretamente no chat (por exemplo, *"What is the average product rating by brand?"*).
* **Geração automática de SQL (`Show code`):** A IA interpreta a intenção, traduz a pergunta para uma consulta SQL otimizada sobre a camada Gold e executa a agregação no Lakehouse.
* **Resumo automatizado de insights:** O agente entrega uma síntese textual clara dos resultados (no exemplo abaixo, destacando a variação de avaliações médias entre **2.53** e **4.91**, com *Generic Motors*, *Puma* e *Knoll* no topo).
* **Visualização interativa:** Junto à resposta, o Genie gera gráficos dinâmicos para facilitar a análise exploratória e a tomada de decisão.

<img width="1917" height="898" alt="Captura de tela 2026-12-11 143501" src="https://github.com/user-attachments/assets/36185e05-ac4d-48ec-b680-36e21165cd02" />

## 📈 2. Dashboard Analítico (Databricks AI/BI Dashboards)

Além do consumo via agente de IA, os dados consolidados em `sales_api.gold.vw_sales_details` alimentam um **AI/BI Dashboard** estruturado em duas páginas para acompanhamento contínuo dos resultados:

### Visão Executiva
Página voltada ao acompanhamento gerencial das vendas, reunindo os principais indicadores de desempenho e consolidados financeiros da operação.

<img width="1917" height="911" alt="Captura de tela 2026-12-11 151628" src="https://github.com/user-attachments/assets/b7aa1946-2fe7-4790-9bec-9c8d3920ac45" />

### Clientes, Mapas e Produtos
Página focada na análise detalhada do perfil demográfico dos clientes, distribuição geográfica em mapas e desempenho por produtos, categorias e marcas.

<img width="1917" height="862" alt="Captura de tela 2026-12-11 151608" src="https://github.com/user-attachments/assets/2c058932-9b3e-474f-953b-0e7e96756722" />

---

# ▶ Como executar

## 1. Configurar o Catálogo e Schemas no Databricks

No Databricks SQL Editor ou em uma célula de notebook, execute:

```sql
CREATE CATALOG IF NOT EXISTS sales_api;
CREATE SCHEMA IF NOT EXISTS sales_api.bronze;
CREATE SCHEMA IF NOT EXISTS sales_api.silver;
CREATE SCHEMA IF NOT EXISTS sales_api.gold;

```

## 2. Importar o Código

* Importe os scripts da pasta `src/` para o seu Workspace do Databricks.

## 3. Configurar o Workflow (Job)

1. Vá em **Workflows** $\rightarrow$ **Create Job**.
2. Crie as 3 tarefas encadeadas conforme a estrutura descrita na seção de Orquestração.
3. Clique em **Run Now** para disparar o pipeline completo de ponta a ponta.

---

# 🛡️ Boas Práticas e Qualidade de Software

Este projeto implementa rigorosos padrões de engenharia de software para garantir escalabilidade e manutenção:

1. **Gestão de Dependências**: Uso da ferramenta `uv` em conjunto com `pyproject.toml` para um controle rápido, reproduzível e isolado do ambiente virtual.
2. **Qualidade de Código**: Código inspecionado, formatado e analisado pelo `ruff` (superando linting e auto-formatação tradicionais).
3. **Parametrização**: Remoção de *hardcodings* (código fixo) usando o pacote `os` do Python para resgatar configurações vitais via variáveis de ambiente (ex: `CATALOG_NAME` e URLs baseadas no `.env.example`).
4. **Validação de Contrato (Data Quality)**: Payload oriundo da API validado pela estrutura estrita do **Pydantic** antes de integrar ao *Delta Lake*, evitando inserção de valores ou tipos indesejados.
5. **Testes (Test-Driven)**: Suíte focada desenvolvida via **Pytest**.
   - Os testes da ingestão isolam a rede real usando o `requests_mock`.
   - Os testes analíticos (Silver e Gold) rodam um **PySpark local (`local[1]`) via fixture** gerada para que o CI verifique `joins` e `selects` sem inflar recursos da nuvem.
6. **Integração Contínua (CI)**: Um fluxo CI em **GitHub Actions** (`ci.yml`) configurado na branch `main` executa as validações do código (ruff) e de lógica (pytest) em toda abertura de *Pull Request* ou *Push*.

---

# 📈 Melhorias Futuras

* Implementação de carga incremental (SCD Type 2) para a dimensão de clientes na Silver
* Adição de suporte a alertas e notificações em caso de falhas na execução do Job
* Automação de testes de qualidade de dados com regras de expectativa (*Expectations*) do Delta Live Tables
* Integração contínua e deploy dos notebooks via Databricks Asset Bundles (DABs) e GitHub Actions
* Conexão da camada Gold com painéis do Power BI via DirectQuery / Databricks SQL Warehouse

---

# 👨‍💻 Autor

**Rian Freires Da Costa Silva**

