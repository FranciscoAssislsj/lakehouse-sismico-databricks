# Lakehouse Sísmico · Databricks

Pipeline de dados de terremotos em **arquitetura medalhão** (Bronze → Silver → Gold) no Databricks. Ele
consome dois catálogos sísmicos públicos, **USGS** (EUA) e **EMSC** (Europa), unifica os dois num só contrato e
responde à pergunta de negócio de uma resseguradora:

> **Onde o chão treme, com que força, com que frequência, e quanto a primeira estimativa erra?**

O deploy e a orquestração são feitos com **Databricks Asset Bundles (DABs)**: um único job serverless roda as
três camadas na ordem certa.

---

## Sumário

- [Visão geral](#visão-geral)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Fontes de dados](#fontes-de-dados)
- [Camada Bronze · `bronze_ingestao.py`](#camada-bronze--bronze_ingestaopy)
- [Camada Silver · `03_silver.py`](#camada-silver--03_silverpy)
- [Camada Gold · `04_gold.py`](#camada-gold--04_goldpy)
- [O job e o bundle](#o-job-e-o-bundle)
- [Como rodar](#como-rodar)
- [Decisões de projeto](#decisões-de-projeto)
- [Solução de problemas](#solução-de-problemas)

---

## Visão geral

```mermaid
flowchart LR
    subgraph APIs FDSN
        U[USGS<br/>earthquake.usgs.gov]
        E[EMSC<br/>seismicportal.eu]
    end

    subgraph Bronze
        LU[/landing/terremotos/usgs/]
        LE[/landing/terremotos/emsc/]
        BU[(bronze.usgs_raw)]
        BE[(bronze.emsc_raw)]
    end

    subgraph Silver
        S[(silver.eventos)]
    end

    subgraph Gold
        G1[(terremotos_por_mes)]
        G2[(terremotos_por_magnitude)]
        G3[(terremotos_por_regiao)]
    end

    U -->|/count + /query| LU -->|Auto Loader| BU
    E -->|/count + /query| LE -->|Auto Loader| BE
    BU -->|normalizar_usgs + MERGE| S
    BE -->|normalizar_emsc + MERGE| S
    S --> G1 & G2 & G3
```

| Camada | Notebook | Grão | Como grava |
|---|---|---|---|
| **Bronze** | `src/bronze_ingestao.py` | 1 linha = 1 resposta da API (1 mês) | Auto Loader incremental, append |
| **Silver** | `src/03_silver.py` | 1 linha = 1 evento por fonte, na revisão mais nova | `MERGE` idempotente por `(fonte, id)` |
| **Gold** | `src/04_gold.py` | agregados (mês, magnitude, região) por fonte | `CREATE OR REPLACE`, recalculada inteira |

Tudo fica no catálogo Unity Catalog **`sismos`**, com os schemas `bronze`, `silver` e `gold`.

---

## Estrutura do repositório

```
.
├── databricks.yml                       # configuração do bundle: nome, variáveis, targets dev/prod
├── resources/
│   └── lakehouse_sismico.job.yml        # job pipeline_terremotos (5 tasks)
├── src/
│   ├── bronze_ingestao.py               # API → landing → Bronze
│   ├── 03_silver.py                     # Bronze → Silver
│   └── 04_gold.py                       # Silver → Gold
└── .gitignore
```

Os notebooks estão no formato *source* do Databricks (`# Databricks notebook source`) e declaram no cabeçalho
o ambiente serverless que usam (`environment_version = "6"`).

---

## Fontes de dados

As duas fontes seguem o padrão **FDSN Event Web Service**, mas "mesmo padrão" não quer dizer "mesmo contrato".
As diferenças abaixo moldaram o código:

| | USGS | EMSC |
|---|---|---|
| URL base | `https://earthquake.usgs.gov/fdsnws/event/1` | `https://www.seismicportal.eu/fdsnws/event/1` |
| `format` | `geojson` | `json` (sem ele, o `/count` responde **XML**) |
| `/count` | `{"count", "maxAllowed"}` | só `{"count"}`; o limite (20.000) é documentado, mas não vem na resposta |
| Pedido grande demais | HTTP `400` | HTTP `413` |
| `endtime=2025-08-01` | até 01/08 00:00 | **inclui o dia 01/08 inteiro**: com data pura, os meses se sobrepõem |
| ID do evento | `id` | `id` (= `properties.unid`) |
| Horário / revisão | `time`, `updated` em **ms desde 1970** | `time`, `lastupdate` em **texto ISO 8601** |
| Tipo do evento | `type` = `earthquake` | `evtype` = `ke` (*known earthquake*) |
| Lugar | `place` | `flynn_region` |

Filtro aplicado na extração: **magnitude ≥ 2,5**.

---

## Camada Bronze · `bronze_ingestao.py`

Um único notebook de Bronze para o tópico *terremotos*. A fonte é parâmetro. Tudo o que muda de uma fonte
para outra fica **só** no dicionário `FONTES`; o resto do código não sabe de onde o dado vem.

> **Regra:** nova fonte de terremoto = nova entrada em `FONTES`, nunca um notebook copiado.

### Parâmetros

| Widget | Valores | Padrão | Para que serve |
|---|---|---|---|
| `fonte` | `usgs`, `emsc` | `usgs` | Qual catálogo extrair e carregar |
| `ano` | ano com 4 dígitos | `2025` | Ano extraído, mês a mês |
| `extrair` | `sim`, `nao` | `sim` | `nao` pula a chamada à API e carrega só o que já está na landing (o "plano B") |

### Saídas

| O quê | Onde |
|---|---|
| Arquivos brutos | `/Volumes/sismos/bronze/landing/terremotos/<fonte>/ano=AAAA/mes=MM.geojson` |
| Tabela Bronze | `sismos.bronze.<fonte>_raw` (`usgs_raw`, `emsc_raw`) |
| Checkpoint | `/Volumes/sismos/bronze/checkpoints/terremotos/<fonte>` (um por fonte) |

O notebook cria, se não existirem, o catálogo `sismos`, o schema `sismos.bronze` e os volumes `landing` e
`checkpoints`.

### Etapas

1. **Extração (API → landing)**, um mês por vez:
   - monta a janela do mês **sempre com hora** (`T00:00:00`). Isso resolve a sobreposição do EMSC e não muda nada no USGS;
   - chama `/count` e aborta se o total passar do limite da fonte;
   - chama `/query` e confere que vieram exatamente `count` eventos;
   - grava o JSON cru em `mes=MM.geojson`;
   - repete em caso de `429` ou `5xx`, com espera exponencial (1, 2, 4, 8, 16 s). Um `4xx` significa pedido errado e falha na hora;
   - um mês que falha não derruba os outros: no fim, o notebook falha listando os meses com problema.
2. **Carga (landing → Bronze)** com **Auto Loader** (`cloudFiles`) e `trigger(availableNow=True)`:
   lê só os arquivos novos, infere o schema (guardado em `<checkpoint>/_schema`) e adiciona `_ingested_at` e
   `_source_file`. A Bronze guarda o JSON **como veio**: um array `features` por linha.
3. **Conferências**: para cada mês, compara `metadata.count` (o que a API disse) com `size(features)` (o que
   chegou na Bronze) e mostra o `DESCRIBE HISTORY` da tabela.

### A armadilha do checkpoint

O checkpoint é a memória de **uma** consulta de streaming: quais arquivos ela já viu e com qual schema. Num teste
no Free Edition, usar o mesmo checkpoint para EMSC e depois USGS falhou com `LOCATION_OVERLAP`. Fora do Unity
Catalog, o mesmo erro pode passar **sem aviso** (arquivos tratados como já lidos, schema de uma fonte aplicado à
outra), e a única saída é apagar o checkpoint e reprocessar tudo.

Por isso o caminho do checkpoint deriva do mesmo `<tópico>/<fonte>` da landing: **um checkpoint por fonte**.

---

## Camada Silver · `03_silver.py`

Traduz as duas Bronzes para **um** contrato, na tabela `sismos.silver.eventos`.

### Parâmetros

| Widget | Valores | Padrão | Para que serve |
|---|---|---|---|
| `fonte` | `usgs`, `emsc` | `usgs` | Qual Bronze ler |
| `simular_revisao` | `nao`, `sim` | `nao` | Didático: simula uma revisão de magnitude (só com `fonte = usgs`) |

### As quatro promessas da Silver

1. **Grão.** Uma linha por evento: o array `features` vira linhas com `explode`.
2. **Tipo.** Mesmos nomes, mesmos tipos e mesmo vocabulário para as duas fontes, com uma função de tradução por
   fonte (`normalizar_usgs`, `normalizar_emsc`).
3. **Escopo.** Nada é descartado: explosões de mina e outros eventos ficam na tabela, identificados pela coluna
   `tipo`. Quem filtra é a Gold.
4. **Versão.** `MERGE` por `(fonte, id)`: evento novo entra, revisão mais nova atualiza, versão velha é ignorada.

### Contrato da tabela `sismos.silver.eventos`

A tabela é criada com **schema explícito** (não inferido), com `COMMENT` em cada coluna e **Change Data Feed**
ligado (`delta.enableChangeDataFeed = true`).

| Coluna | Tipo | USGS | EMSC |
|---|---|---|---|
| `fonte` | STRING | `'usgs'` | `'emsc'` |
| `id` | STRING | `id` | `id` |
| `evento_em` | TIMESTAMP (UTC) | `timestamp_millis(time)` | `to_timestamp(time)` |
| `atualizado_em` | TIMESTAMP (UTC) | `timestamp_millis(updated)` | `to_timestamp(lastupdate)` |
| `magnitude` | DOUBLE | `mag` | `mag` |
| `tipo_magnitude` | STRING | `lower(magType)` | `lower(magtype)` |
| `lugar` | STRING | `place` | `flynn_region` |
| `longitude`, `latitude` | DOUBLE | `geometry.coordinates[0]`, `[1]` | `properties.lon`, `lat` |
| `profundidade_km` | DOUBLE | `coordinates[2]` | `properties.depth` (**não** `coordinates[2]`, que vem com sinal invertido) |
| `tipo` | STRING | `type` | `ke`/`fe` → `earthquake`; o resto → `emsc:<código>` |
| `status` | STRING | `status` | nulo |
| `tsunami` | BOOLEAN | `tsunami = 1` | nulo |
| `significancia` | INT | `sig` | nulo |
| `rede` | STRING | `net` | `auth` |
| `alerta` | STRING | `alert` (PAGER) | nulo |
| `url` | STRING | `url` | montada a partir do `unid` |
| `_arquivo_origem` | STRING | arquivo da landing | arquivo da landing |
| `_atualizado_na_silver` | TIMESTAMP | momento do `MERGE` | momento do `MERGE` |

Chave: `PRIMARY KEY (fonte, id)`. No Unity Catalog ela é **informativa**: documenta a chave, mas não impede
duplicatas. Quem garante a unicidade é o `MERGE`.

### Fluxo

1. **Explode** `features` → uma linha por evento.
2. **Normaliza** com a função da fonte e reordena as colunas pelo contrato lido da própria tabela (se faltar ou
   sobrar coluna, o erro aparece aqui).
3. **Deduplica** com uma janela `row_number()` por `(fonte, id)`, ordenada por `atualizado_em DESC`. Sem isso, o
   `MERGE` falharia com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` quando a Bronze tiver o mesmo evento
   em mais de um arquivo.
4. **MERGE**:

   ```sql
   MERGE INTO sismos.silver.eventos AS t
   USING origem AS s
   ON t.fonte = '<fonte>' AND t.fonte = s.fonte AND t.id = s.id
   WHEN MATCHED AND s.atualizado_em > t.atualizado_em THEN UPDATE SET *
   WHEN NOT MATCHED THEN INSERT *
   ```

   | A origem traz | A Silver tem | Resultado |
   |---|---|---|
   | `(fonte, id)` novo | nada | **INSERT** |
   | revisão mais nova | versão anterior | **UPDATE** |
   | mesma revisão ou mais velha | o evento | **nada** |

   Por isso a Silver é **idempotente**: a segunda execução seguida mexe em **zero linhas**, e reler a Bronze antiga
   nunca desfaz uma revisão mais nova.
5. **Conferências**: eventos na Bronze × linhas na Silver × IDs distintos × chaves nulas, por fonte, e a contagem por
   `tipo`.

### Simulação de revisão (didática)

Com `fonte = usgs` e `simular_revisao = sim`, o notebook:

1. anota a versão atual da tabela;
2. "revisa" o terremoto de Kamchatka (`us6000qw60`) de magnitude 8,8 para **8,9**;
3. mostra o antes e o depois no **Change Data Feed** (`table_changes`);
4. roda o `MERGE` da Bronze de novo e mostra que a versão antiga **não** sobrescreve a revisão;
5. desfaz tudo com `RESTORE TABLE ... TO VERSION AS OF`.

> Não use `simular_revisao = sim` no job: ele existe só para a aula.

### Curiosidades do dado

- O mesmo terremoto aparece nas duas fontes com IDs diferentes e até um segundo de diferença no horário. Por isso a
  chave inclui a `fonte`.
- Há eventos com **profundidade negativa** nas duas fontes. Não é erro: a profundidade é medida a partir do nível do
  mar, e um tremor sob uma montanha pode estar acima dele. Uma regra "profundidade ≥ 0" jogaria fora dado bom.
- Todos os horários estão em **UTC**. Converter para o fuso de quem lê é trabalho da consulta.

---

## Camada Gold · `04_gold.py`

Notebook 100% SQL. Considera só `tipo = 'earthquake'` e é recalculado inteiro a cada execução
(`CREATE OR REPLACE`). A Gold é pequena e totalmente derivada da Silver, então não há histórico a perder (e o Delta
guarda as versões anteriores mesmo assim).

> **Nunca some as fontes.** O mesmo terremoto está nos dois catálogos. Toda tabela Gold tem a coluna `fonte`, e as
> duas visões ficam lado a lado.

| Tabela | Grão | Colunas | Responde |
|---|---|---|---|
| `sismos.gold.terremotos_por_mes` | mês × fonte | `terremotos`, `magnitude_media`, `magnitude_max`, `m5_ou_mais` | **Com que frequência** |
| `sismos.gold.terremotos_por_magnitude` | grau inteiro × fonte | `terremotos`, `pct_da_fonte` (soma 100 por fonte) | **Com que força** |
| `sismos.gold.terremotos_por_regiao` | região × fonte | `m5_ou_mais`, `terremotos`, `magnitude_max`, `profundidade_media_km` | **Onde** |

Detalhes:

- **Região:** no USGS, é o trecho depois da última vírgula de `place`; no EMSC, o fim da região Flinn-Engdahl, em
  *Title Case*.
- **Ordene regiões por `m5_ou_mais`.** Abaixo de magnitude 5, a contagem mede mais **onde há sismógrafo** do que
  onde há terremoto.
- O notebook também mostra as fontes lado a lado com `FILTER (WHERE ...)`, sem `PIVOT`, e confere que o total na
  Gold bate com o total de terremotos na Silver.

A quarta pergunta, **quanto a primeira estimativa erra**, depende do Change Data Feed acumulando revisões ao longo
do tempo e fica para a próxima etapa do projeto.

---

## O job e o bundle

O bundle (`databricks.yml`) define o job **`pipeline_terremotos`** (`resources/lakehouse_sismico.job.yml`):

```mermaid
flowchart LR
    BU[bronze_usgs] --> SU[silver_usgs]
    BE[bronze_emsc] --> SE[silver_emsc]
    SU --> SE
    SE --> G[gold]
```

- As duas Bronzes rodam **em paralelo**: cada uma tem landing, tabela e checkpoint próprios.
- As duas Silvers rodam **em sequência**: as duas fazem `MERGE` na mesma tabela, e assim evitam conflito de escrita
  concorrente.
- `max_concurrent_runs: 1`: duas execuções do job nunca se sobrepõem.
- Nenhum cluster é declarado: as tasks rodam em **serverless**.

### Parâmetros do job

| Parâmetro | Padrão | Efeito |
|---|---|---|
| `ano` | `2025` | Ano extraído pela Bronze |
| `extrair` | `nao` | Com `nao`, o job **não chama as APIs** e só carrega o que já está na landing. Use `sim` para baixar os dados |

> Na primeira execução num workspace novo, a landing está vazia: rode com `extrair=sim`.

### Targets

| Target | Modo | Observação |
|---|---|---|
| `dev` (padrão) | `development` | Recursos ganham o prefixo `[dev <usuário>]` e agendamentos ficam pausados |
| `prod` | `production` | Deploy em `/Workspace/Users/<usuário>/.bundle/lakehouse_sismico/prod` |

> Os notebooks usam o catálogo `sismos` fixo no código. Por isso, `dev` e `prod` escrevem nas **mesmas tabelas**.
> Para isolar os ambientes, parametrize o catálogo nos notebooks e passe-o pelo bundle.

---

## Como rodar

### Pré-requisitos

- Workspace Databricks com **Unity Catalog** e **serverless** habilitados (funciona no Free Edition).
- Permissão para criar catálogo, schema e volume (ou um catálogo `sismos` já criado).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) **v0.218+**.

### 1. Autenticar

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
```

Se usar outro workspace, ajuste o `host` dos targets em `databricks.yml`.

### 2. Validar e fazer o deploy

```bash
databricks bundle validate --strict -t dev --profile lakehouse
databricks bundle deploy -t dev --profile lakehouse
```

### 3. Executar o pipeline

```bash
# primeira carga: baixa os dados das APIs
databricks bundle run pipeline_terremotos -t dev --profile lakehouse --params extrair=sim,ano=2025

# execuções seguintes, sem chamar as APIs
databricks bundle run pipeline_terremotos -t dev --profile lakehouse
```

### Rodar os notebooks à mão

Os notebooks também funcionam de forma interativa, na ordem abaixo, trocando o widget `fonte`:

1. `bronze_ingestao` com `fonte=usgs`, depois com `fonte=emsc`;
2. `03_silver` com `fonte=usgs`, depois com `fonte=emsc`;
3. `04_gold`.

### Recomeçar do zero

- **Silver:** não tem checkpoint; é derivada da Bronze inteira. `DROP TABLE sismos.silver.eventos` e rode de novo,
  uma vez por fonte (há uma célula comentada no fim do notebook para isso).
- **Gold:** é recriada a cada execução.
- **Bronze:** para reprocessar uma fonte, apague a tabela `<fonte>_raw` **e** o checkpoint
  `/Volumes/sismos/bronze/checkpoints/terremotos/<fonte>` juntos.

---

## Decisões de projeto

| Decisão | Por quê |
|---|---|
| Um notebook de Bronze, fonte como parâmetro | Evita cópias divergentes; nova fonte = nova entrada em `FONTES` |
| Bronze guarda o JSON como veio | Renomear campos é trabalho da Silver; a Bronze é o registro fiel da fonte |
| Um checkpoint por fonte | Checkpoint compartilhado mistura memória e schema das fontes (`LOCATION_OVERLAP`) |
| Janela de datas sempre com hora | O EMSC trata data pura como o dia inteiro e duplicaria eventos entre meses |
| Conferir `/count` × `/query` | Detecta resposta truncada antes de gravar |
| Schema explícito na Silver | O `CREATE TABLE` é o contrato; os `COMMENT` aparecem no Catalog Explorer |
| Chave `(fonte, id)` | O mesmo evento tem IDs diferentes em cada catálogo, e nada impede colisão de IDs entre eles |
| `MERGE` com `atualizado_em` mais novo | Idempotência e proteção contra versão velha sobrescrevendo revisão |
| Silver não filtra por tipo | Filtrar ali decidiria por todos os consumidores; a Gold, que conhece a pergunta, filtra |
| Change Data Feed ligado desde o início | Vai medir quanto a primeira estimativa de magnitude erra |
| Gold com `CREATE OR REPLACE` | Pequena e derivada: recalcular é mais simples e não perde nada |
| Gold nunca soma as fontes | Somar contaria o mesmo terremoto duas vezes |

---

## Solução de problemas

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `LOCATION_OVERLAP` no Auto Loader | Checkpoint compartilhado entre fontes | Garanta um checkpoint por fonte; apague o checkpoint e a tabela afetados |
| `X eventos passa do limite de Y` | Mês com mais eventos que o limite da API | Divida a janela (ex.: quinzenas) ou aumente `minmagnitude` |
| `/count disse X, vieram Y` | Resposta truncada ou dado mudou entre as chamadas | Rode de novo o mês afetado |
| `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | Mesmo `(fonte, id)` duplicado na origem | Verifique a etapa de deduplicação da Silver |
| Job termina rápido e a Bronze fica vazia | `extrair=nao` com a landing vazia | Rode com `--params extrair=sim` |
| `bundle validate` falha com `invalid_grant` | Token do perfil expirado | `databricks auth login --profile <perfil>` |
