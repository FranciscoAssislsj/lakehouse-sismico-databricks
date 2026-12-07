# Lakehouse Sísmico - Databricks

**Pipeline de dados de ponta a ponta no Databricks que extrai, unifica e modela eventos sísmicos de dois catálogos
internacionais (USGS e EMSC), em arquitetura medalhão sobre Delta Lake e Unity Catalog, com orquestração e deploy
declarados como código via Databricks Asset Bundles.**

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

---

## Sumário

- [Lakehouse Sísmico - Databricks](#lakehouse-sísmico---databricks)
  - [Sumário](#sumário)
  - [1. Contexto e objetivo](#1-contexto-e-objetivo)
  - [2. Escopo](#2-escopo)
  - [3. Arquitetura](#3-arquitetura)
  - [4. Stack](#4-stack)
  - [5. Camadas em detalhe](#5-camadas-em-detalhe)
    - [5.1 Extração: API → landing](#51-extração-api--landing)
    - [5.2 Bronze: landing → Delta](#52-bronze-landing--delta)
    - [5.3 Silver: Bronze → contrato único](#53-silver-bronze--contrato-único)
    - [5.4 Gold: Silver → respostas](#54-gold-silver--respostas)
  - [6. Decisões de engenharia](#6-decisões-de-engenharia)
    - [6.1 "Mesmo padrão" não é "mesmo contrato"](#61-mesmo-padrão-não-é-mesmo-contrato)
    - [6.2 Um checkpoint por fonte, por construção](#62-um-checkpoint-por-fonte-por-construção)
    - [6.3 `MERGE` condicional: idempotência e proteção contra regressão](#63-merge-condicional-idempotência-e-proteção-contra-regressão)
    - [6.4 Change Data Feed ligado desde a criação](#64-change-data-feed-ligado-desde-a-criação)
    - [6.5 Modelagem orientada ao dado](#65-modelagem-orientada-ao-dado)
  - [7. Modelo de dados](#7-modelo-de-dados)
    - [Bronze · `sismos.bronze.<fonte>_raw`](#bronze--sismosbronzefonte_raw)
    - [Silver · `sismos.silver.eventos`](#silver--sismossilvereventos)
    - [Gold · `sismos.gold.*`](#gold--sismosgold)
  - [8. Qualidade de dados](#8-qualidade-de-dados)
  - [9. Orquestração e deploy](#9-orquestração-e-deploy)
  - [10. Como executar](#10-como-executar)
  - [11. Operação](#11-operação)
  - [12. Limitações conhecidas](#12-limitações-conhecidas)
  - [13. Roadmap](#13-roadmap)
  - [14. Estrutura do repositório](#14-estrutura-do-repositório)

---

## 1. Contexto e objetivo

O projeto parte de uma pergunta de negócio típica de uma **resseguradora**, empresa que precifica o risco de
catástrofes naturais:

> **Onde o chão treme, com que força, com que frequência, e quanto a primeira estimativa de um terremoto erra?**

Responder a isso exige mais do que baixar um CSV. Os dados vêm de **agências diferentes**, com contratos de API
diferentes, e **mudam depois de publicados**: a magnitude de um terremoto é revisada horas ou dias depois do evento.
Um pipeline que só sobrescreve o dado perde justamente a informação que mede a incerteza da primeira estimativa.

O objetivo do projeto é entregar uma base analítica que seja:

- **confiável**: cada camada reconcilia sua contagem com a anterior e com a própria API;
- **idempotente**: reprocessar não duplica nem altera dado;
- **auditável**: cada revisão de evento fica registrada, com o valor antes e depois;
- **extensível**: incluir uma nova agência sísmica é configuração, não um notebook copiado;
- **reprodutível**: infraestrutura do job versionada em Git e implantada pela CLI.

## 2. Escopo

| Item | Definição |
|---|---|
| Fontes | [USGS](https://earthquake.usgs.gov/fdsnws/event/1/) (EUA) e [EMSC](https://www.seismicportal.eu/fdsn-ws.html) (Europa), ambas no padrão FDSN Event |
| Filtro de extração | Magnitude ≥ 2,5, janela mensal, ano parametrizável (padrão 2025) |
| Granularidade final | Um evento por linha e por fonte, na revisão mais recente |
| Consumo | Tabelas Gold de frequência (mês), intensidade (grau de magnitude) e localização (região) |
| Fora do escopo, por ora | Carga incremental diária, medição do erro da primeira estimativa e dashboard (ver [Roadmap](#13-roadmap)) |

---

## 3. Arquitetura

```mermaid
flowchart LR
    subgraph Fontes["APIs FDSN"]
        U[USGS]
        E[EMSC]
    end

    subgraph Bronze["Bronze · dado bruto"]
        L[/Volume landing<br/>1 GeoJSON por mês e fonte/]
        BU[(usgs_raw)]
        BE[(emsc_raw)]
    end

    subgraph Silver["Silver · dado confiável"]
        S[(eventos<br/>CDF ligado)]
    end

    subgraph Gold["Gold · dado de negócio"]
        G1[(terremotos_por_mes)]
        G2[(terremotos_por_magnitude)]
        G3[(terremotos_por_regiao)]
    end

    U & E -->|requests + retry + /count| L
    L -->|Auto Loader<br/>availableNow| BU & BE
    BU & BE -->|normalização por fonte<br/>+ MERGE condicional| S
    S -->|Spark SQL<br/>CREATE OR REPLACE| G1 & G2 & G3
```

Todos os objetos ficam no catálogo `sismos` do **Unity Catalog**, com os schemas `bronze`, `silver` e `gold`.
Arquivos brutos e checkpoints ficam em **Volumes** gerenciados (`sismos.bronze.landing` e
`sismos.bronze.checkpoints`), sem dependência de caminhos DBFS ou de credenciais de storage no código.

| Camada | Responsabilidade | Estratégia de escrita | Técnica principal |
|---|---|---|---|
| **Bronze** | Guardar a resposta da API exatamente como veio | Append incremental | Auto Loader (`cloudFiles`), `trigger(availableNow)`, um checkpoint por fonte |
| **Silver** | Um evento por linha, as duas fontes num contrato único, sempre na revisão mais nova | Upsert condicional | `explode`, normalização por fonte, deduplicação por window function, `MERGE`, Change Data Feed |
| **Gold** | Agregados prontos para a pergunta de negócio, separados por fonte | Recomputação total | Spark SQL, `count_if`, `FILTER`, window functions, `CREATE OR REPLACE` |

---

## 4. Stack

| Categoria | Tecnologias |
|---|---|
| Plataforma | Databricks com compute **serverless** (environment version 6) |
| Governança | Unity Catalog (catálogo, schemas, Volumes, comentários de tabela e coluna, chave primária informativa) |
| Processamento | PySpark, Spark SQL, Structured Streaming |
| Armazenamento | Delta Lake: `MERGE`, Change Data Feed, Time Travel, `RESTORE`, `DESCRIBE HISTORY` |
| Ingestão | Python `requests` (extração) e Auto Loader (carga) |
| Orquestração | Lakeflow Jobs, com tasks paralelas e dependências explícitas |
| Infraestrutura como código | Databricks Asset Bundles e Databricks CLI, com alvos `dev` e `prod` |
| Versionamento | Git e GitHub, fluxo `develop` → `main` via pull request |

---

## 5. Camadas em detalhe

### 5.1 Extração: API → landing

Um único notebook ([src/bronze_ingestao.py](src/bronze_ingestao.py)) atende às duas fontes. Tudo o que difere entre
elas está num dicionário de configuração:

```python
FONTES = {
    "usgs": {"api": "https://earthquake.usgs.gov/fdsnws/event/1", "format": "geojson", "limite": None},
    "emsc": {"api": "https://www.seismicportal.eu/fdsnws/event/1", "format": "json",    "limite": 20000},
}
```

Para cada mês do ano, o fluxo é:

1. **Pré-checagem** no endpoint `/count`: se o volume do mês passar do limite da API, o mês falha antes de baixar
   uma resposta que viria truncada ou seria recusada.
2. **Download** no endpoint `/query`, com **retry e backoff exponencial** (1, 2, 4, 8 e 16 s) para `429` e `5xx`.
   Erros `4xx` não são repetidos, porque indicam pedido errado, e não instabilidade.
3. **Pós-checagem**: o número de eventos recebidos precisa bater com o `/count`. Se não bater, nada é gravado.
4. **Gravação** em `landing/terremotos/<fonte>/ano=AAAA/mes=MM.geojson`.

Uma falha em um mês não interrompe os outros. No fim, a task falha listando exatamente quais meses deram erro, o
que torna o reprocessamento cirúrgico.

### 5.2 Bronze: landing → Delta

O Auto Loader lê a landing de cada fonte de forma incremental, com `trigger(availableNow=True)`: processa o que é
novo e encerra, o que permite usar streaming num job em lote, sem cluster ligado entre execuções. Cada linha da
Bronze é uma resposta da API (um mês), acrescida das colunas técnicas `_ingested_at` e `_source_file`.

### 5.3 Silver: Bronze → contrato único

[src/03_silver.py](src/03_silver.py) cumpre quatro garantias:

| Garantia | Como |
|---|---|
| **Grão** | `explode` do array `features`: uma linha por evento |
| **Tipo** | Uma função de normalização por fonte traduz nomes, tipos e vocabulários para o schema explícito da tabela |
| **Escopo** | Nada é descartado; a coluna `tipo` classifica o evento (terremoto, explosão de mina, não confirmado...) |
| **Versão** | Deduplicação por `(fonte, id)` e `MERGE` que só aceita revisões mais novas |

### 5.4 Gold: Silver → respostas

[src/04_gold.py](src/04_gold.py) filtra `tipo = 'earthquake'` e materializa três tabelas, uma por eixo da pergunta
de negócio. A Gold é **recalculada inteira** a cada execução: é pequena (dezenas a centenas de linhas), totalmente
derivada da Silver e versionada pelo Delta, então a recomputação é mais simples e mais segura do que manter
agregados incrementais.

---

## 6. Decisões de engenharia

As decisões abaixo saíram de problemas encontrados ao olhar o dado real, e não de suposições.

### 6.1 "Mesmo padrão" não é "mesmo contrato"

USGS e EMSC seguem o FDSN, mas divergem em quase tudo:

| | USGS | EMSC |
|---|---|---|
| `format` | `geojson` | `json` (sem ele, o `/count` responde XML) |
| Limite por pedido | informado no `/count` (`maxAllowed`) | 20.000, apenas documentado |
| Pedido grande demais | `400` | `413` |
| `endtime=2025-08-01` | até 01/08 00:00 | **inclui o dia 01/08 inteiro** |
| Datas | milissegundos desde 1970 | texto ISO 8601 |
| Profundidade | `coordinates[2]`, positiva para baixo | `properties.depth`; o `coordinates[2]` vem **com sinal invertido** |
| Tipo de evento | `earthquake`, `mining explosion`... | códigos de duas letras (`ke`, `fe`, `se`...) |
| Local | `place` (texto livre) | `flynn_region` (região Flinn-Engdahl) |

**Decisão:** a Bronze guarda o dado como veio. A tradução fica concentrada na Silver, em `normalizar_usgs` e
`normalizar_emsc`, despachadas por um dicionário. As janelas de extração sempre levam hora explícita
(`T00:00:00`), o que evita a **duplicação de eventos na virada do mês** no EMSC sem afetar o USGS.

### 6.2 Um checkpoint por fonte, por construção

Nos testes, reaproveitar o checkpoint do Auto Loader entre as fontes gerou `LOCATION_OVERLAP`: a consulta do USGS
herdou a lista de arquivos e o schema inferido do EMSC. Fora do Unity Catalog, essa falha pode passar **sem erro**,
com arquivos tratados como já lidos e o schema de uma fonte aplicado à outra. A correção exige apagar o checkpoint e
reprocessar tudo.

**Decisão:** o caminho do checkpoint é derivado do mesmo `<tópico>/<fonte>` da landing e da tabela. Não existe
configuração que permita duas fontes compartilharem um checkpoint.

### 6.3 `MERGE` condicional: idempotência e proteção contra regressão

```sql
MERGE INTO sismos.silver.eventos AS t
USING origem AS s
ON t.fonte = '<fonte>' AND t.fonte = s.fonte AND t.id = s.id
WHEN MATCHED AND s.atualizado_em > t.atualizado_em THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

- **Idempotência:** reprocessar a Bronze inteira afeta **zero linhas**.
- **Proteção contra regressão:** uma versão antiga relida da landing nunca sobrescreve uma revisão mais nova.
- **Escopo da escrita:** o predicado `t.fonte = '<fonte>'` restringe o `MERGE` às linhas da fonte em execução.
- **Pré-condição:** antes do `MERGE`, um `row_number()` por `(fonte, id)`, ordenado por `atualizado_em` e
  desempatado pelo arquivo de origem, garante uma linha por chave e evita o erro
  `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` quando a carga incremental trouxer revisões.

O notebook da Silver tem uma demonstração reprodutível (parâmetro `simular_revisao=sim`): simula a revisão do
terremoto de Kamchatka (julho de 2025) de M8,8 para M8,9, mostra o `update_preimage` e o `update_postimage` no
Change Data Feed, prova que reler a Bronze não desfaz a revisão e devolve a tabela ao estado original com `RESTORE`.

### 6.4 Change Data Feed ligado desde a criação

`delta.enableChangeDataFeed = true` vem no `CREATE TABLE` da Silver. O CDF só registra mudanças a partir de quando é
ligado; ligar depois perderia exatamente as primeiras revisões, que são as que mais importam para medir o erro da
estimativa inicial.

### 6.5 Modelagem orientada ao dado

- **Chave composta `(fonte, id)`:** o mesmo terremoto tem IDs diferentes em cada catálogo, e nada garante que dois
  catálogos nunca reutilizem o mesmo ID. A `PRIMARY KEY` no Unity Catalog é informativa: documenta a chave, e quem a
  garante de fato é o `MERGE`.
- **Schema explícito, não inferido:** o `CREATE TABLE` da Silver é o contrato. A normalização termina em
  `.select(*COLUNAS)`, com as colunas lidas da própria tabela, então qualquer divergência falha antes da escrita.
- **A Silver não filtra:** explosões de mina e eventos não confirmados ficam, classificados em `tipo`. O filtro é
  aplicado na Gold, onde a pergunta é conhecida. Os códigos do EMSC sem equivalente ficam visíveis como
  `emsc:<código>`, uma decisão de escopo explícita em vez de um filtro escondido.
- **Profundidade negativa é válida:** tremores sob montanhas ocorrem acima do nível do mar. A regra
  "profundidade ≥ 0" pareceria óbvia e descartaria dado bom.
- **UTC sempre:** a Silver não converte fuso; isso é papel da consulta.
- **Fontes nunca somadas:** grandes terremotos aparecem nos dois catálogos. Toda tabela Gold mantém `fonte` no grão.
- **Viés de observação documentado:** abaixo de M5, a contagem por região reflete a densidade de sismógrafos mais do
  que a atividade sísmica. Por isso o ranking de regiões ordena por `m5_ou_mais`, e o comentário da tabela avisa.

---

## 7. Modelo de dados

### Bronze · `sismos.bronze.<fonte>_raw`

Uma linha por resposta da API (fonte × mês): `metadata`, `features` (array de eventos), `type`, `ano` (partição da
landing), `_ingested_at` e `_source_file`.

### Silver · `sismos.silver.eventos`

Uma linha por evento e por fonte, na revisão mais recente. Todas as colunas têm `COMMENT` no Unity Catalog.

| Coluna | Tipo | Descrição |
|---|---|---|
| `fonte` 🔑 | STRING | `usgs` ou `emsc` |
| `id` 🔑 | STRING | ID do evento no catálogo de origem |
| `evento_em` | TIMESTAMP | Quando o tremor aconteceu (UTC) |
| `atualizado_em` | TIMESTAMP | Última revisão na fonte (UTC); decide o `MERGE` |
| `magnitude` | DOUBLE | Magnitude do evento |
| `tipo_magnitude` | STRING | Escala, em minúsculas (`mb`, `ml`, `mww`...) |
| `lugar` | STRING | USGS: `place`; EMSC: região Flinn-Engdahl |
| `latitude`, `longitude` | DOUBLE | Epicentro |
| `profundidade_km` | DOUBLE | Positiva para baixo; pode ser negativa |
| `tipo` | STRING | `earthquake`, `mining explosion`, `emsc:<código>`... |
| `status`, `tsunami`, `significancia`, `alerta` | STRING, BOOLEAN, INT, STRING | Exclusivos do USGS; nulos no EMSC |
| `rede` | STRING | Rede que publicou a solução |
| `url` | STRING | Página do evento na fonte |
| `_arquivo_origem` | STRING | Arquivo da landing que originou a versão atual (linhagem) |
| `_atualizado_na_silver` | TIMESTAMP | Quando o `MERGE` gravou esta versão (auditoria) |

### Gold · `sismos.gold.*`

| Tabela | Grão | Eixo da pergunta | Métricas |
|---|---|---|---|
| `terremotos_por_mes` | mês × fonte | Com que frequência | total, magnitude média e máxima, eventos ≥ M5 |
| `terremotos_por_magnitude` | grau inteiro × fonte | Com que força | total e percentual dentro da fonte |
| `terremotos_por_regiao` | região × fonte | Onde | eventos ≥ M5, total, magnitude máxima, profundidade média |

---

## 8. Qualidade de dados

Cada camada se reconcilia com a anterior. As checagens rodam dentro dos próprios notebooks, a cada execução.

| Ponto de controle | Verificação | Efeito em caso de falha |
|---|---|---|
| Extração (antes) | Volume do mês ≤ limite da API | Mês não é baixado; task falha listando o mês |
| Extração (depois) | Eventos recebidos = `/count` | Arquivo não é gravado; task falha listando o mês |
| Bronze | `metadata.count` = `size(features)` por mês | Exibido por mês para inspeção |
| Silver | Eventos na Bronze = linhas na Silver = IDs distintos, por fonte | Exibido por fonte |
| Silver | Nenhum `id`, `evento_em` ou `magnitude` nulo | Contagem de nulos exibida |
| Silver | Contrato de colunas | `select(*COLUNAS)` falha antes do `MERGE` |
| Gold | Total da Gold = terremotos na Silver, por fonte | Exibido por fonte |

O histórico de cada tabela (`DESCRIBE HISTORY`) é consultado ao fim da Bronze e da Silver, com linhas gravadas,
inseridas e atualizadas por versão.

---

## 9. Orquestração e deploy

O job, suas tasks, parâmetros e ambientes são declarados em YAML ([databricks.yml](databricks.yml) e
[resources/lakehouse_sismico.job.yml](resources/lakehouse_sismico.job.yml)) e versionados com o código.

```mermaid
flowchart LR
    BU[bronze_usgs] --> SU[silver_usgs]
    BE[bronze_emsc] --> SE[silver_emsc]
    SU --> SE
    SE --> G[gold]
```

| Decisão | Motivo |
|---|---|
| Bronzes em **paralelo** | Cada fonte tem landing, tabela e checkpoint próprios; não há recurso compartilhado |
| Silvers em **sequência** | Escrevem na mesma tabela Delta; serializar elimina o risco de conflito de escrita concorrente |
| Mesmo notebook, fonte como parâmetro | Uma única implementação por camada; nova fonte não exige nova task de código |
| Compute **serverless** | Sem cluster para dimensionar, manter ou deixar ligado |
| `max_concurrent_runs: 1` | Impede execuções sobrepostas sobre os mesmos checkpoints e tabelas |
| Alvo `dev` em `mode: development` | Recursos prefixados com o usuário e agendamentos pausados |
| Alvo `prod` em `mode: production` | Caminho de deploy fixo por bundle e alvo |

---

## 10. Como executar

**Pré-requisitos:** um workspace Databricks com Unity Catalog e compute serverless (o Free Edition atende), permissão
para criar catálogo, e a [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) instalada.

```bash
# 1. autenticar no workspace
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse

# 2. validar e implantar o bundle no ambiente de desenvolvimento
databricks bundle validate --strict -t dev --profile lakehouse
databricks bundle deploy -t dev --profile lakehouse

# 3. primeira execução: extrai os dados das APIs
databricks bundle run pipeline_terremotos -t dev --profile lakehouse --params extrair=sim,ano=2025

# 4. execuções seguintes: reprocessa a partir do que já está na landing, sem chamar as APIs
databricks bundle run pipeline_terremotos -t dev --profile lakehouse
```

> Para usar outro workspace, ajuste o `host` dos alvos em [databricks.yml](databricks.yml).

| Parâmetro do job | Padrão | Efeito |
|---|---|---|
| `ano` | `2025` | Ano extraído das APIs |
| `extrair` | `nao` | `sim` chama as APIs; `nao` carrega apenas o que já está na landing |

O padrão `extrair=nao` é intencional: uma execução rotineira não depende da disponibilidade das APIs externas, e a
landing funciona como fonte de reprocessamento.

---

## 11. Operação

| Situação | Procedimento |
|---|---|
| Um ou mais meses falharam na extração | A task lista os meses. Reexecute com `extrair=sim` após a causa (geralmente instabilidade da API) |
| Carregar outro ano | Execute com `extrair=sim,ano=<ano>`. A landing é particionada por `ano=` e o Auto Loader só lê arquivos novos |
| Reconstruir a Silver | Apague a tabela e reexecute o job. A Silver é derivada integralmente da Bronze |
| Reconstruir a Gold | Basta reexecutar a task `gold`; as tabelas são recriadas por inteiro |
| Desfazer uma escrita indevida | `RESTORE TABLE ... TO VERSION AS OF <n>`, com a versão obtida em `DESCRIBE HISTORY` |
| Reiniciar a Bronze de uma fonte | Apague a tabela `<fonte>_raw` **e** o checkpoint `checkpoints/terremotos/<fonte>` juntos; um sem o outro deixa o estado inconsistente |

---

## 12. Limitações conhecidas

Registradas aqui de propósito, para orientar a evolução do projeto:

- **Revisões ainda não chegam pela extração.** Reextrair um mês sobrescreve o mesmo arquivo na landing, e o Auto
  Loader, por padrão, não relê um arquivo já processado. A captura de revisões depende da carga incremental com
  arquivos novos (ver Roadmap). Hoje, o caminho de revisão é exercitado pela simulação no notebook da Silver.
- **`dev` e `prod` compartilham o catálogo `sismos`.** Os alvos do bundle isolam o job, mas não os dados. O nome do
  catálogo precisa virar variável do bundle e parâmetro dos notebooks.
- **A Silver relê a Bronze inteira a cada execução.** Correto e idempotente, mas o custo cresce com o histórico.
  Com volume maior, a leitura deve passar a ser incremental (Change Data Feed ou streaming da Bronze).
- **Checagens de qualidade são exibidas, não bloqueantes**, exceto na extração e no contrato de colunas. Uma
  divergência de contagem na Silver ou na Gold não falha o job.
- **Volume por pedido limitado pela API.** Um mês acima do limite da fonte falha de forma controlada; janelas
  menores (semanais) seriam necessárias para filtros de magnitude mais baixos.

---

## 13. Roadmap

- [ ] **Erro da primeira estimativa**: tabela Gold a partir das revisões acumuladas no Change Data Feed.
- [ ] **Carga incremental diária**, com arquivos novos por execução e agendamento do job.
- [ ] **Isolamento de ambientes**: catálogo parametrizado por alvo do bundle.
- [ ] **Qualidade bloqueante**: transformar as reconciliações em asserções que falham a task.
- [ ] **CI**: `databricks bundle validate --strict` a cada pull request.
- [ ] **Dashboard AI/BI** sobre as tabelas Gold.

---

## 14. Estrutura do repositório

```
.
├── databricks.yml                    # bundle: nome, variáveis e alvos (dev/prod)
├── resources/
│   └── lakehouse_sismico.job.yml     # job, tasks, dependências e parâmetros
└── src/
    ├── bronze_ingestao.py            # API → landing → Bronze (genérico por fonte)
    ├── 03_silver.py                  # Bronze → Silver (normalização + MERGE + CDF)
    └── 04_gold.py                    # Silver → Gold (agregados de negócio)
```
