# 🌍 Lakehouse Sísmico

**Pipeline de dados de ponta a ponta no Databricks que coleta, unifica e analisa terremotos de dois catálogos
sísmicos internacionais, em arquitetura medalhão e com deploy automatizado via Databricks Asset Bundles.**

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

---

## 📌 Sobre o projeto

Construí este projeto para responder a uma pergunta de negócio no estilo de uma **resseguradora**, empresa que
precisa precificar o risco de catástrofes naturais:

> **Onde o chão treme, com que força, com que frequência, e quanto a primeira estimativa de um terremoto erra?**

Para isso, desenvolvi um lakehouse que:

- **extrai** os eventos sísmicos de magnitude ≥ 2,5 das APIs públicas do **USGS** (EUA) e do **EMSC** (Europa);
- **ingere** os arquivos brutos de forma incremental com **Auto Loader**;
- **unifica** as duas fontes, que têm formatos, tipos e vocabulários diferentes, num **modelo de dados único**;
- **mantém o histórico de revisões** de cada evento com `MERGE` idempotente e **Change Data Feed**;
- **entrega tabelas analíticas** de frequência, intensidade e localização dos terremotos;
- **orquestra tudo** num job serverless, versionado e implantado com **Databricks Asset Bundles**.

---

## 🏗️ Arquitetura

```mermaid
flowchart LR
    subgraph Fontes["APIs FDSN"]
        U[USGS]
        E[EMSC]
    end

    subgraph Bronze["🥉 Bronze · dado bruto"]
        L[/Volume landing<br/>JSON por mês/]
        BU[(usgs_raw)]
        BE[(emsc_raw)]
    end

    subgraph Silver["🥈 Silver · dado confiável"]
        S[(eventos)]
    end

    subgraph Gold["🥇 Gold · dado de negócio"]
        G1[(terremotos_por_mes)]
        G2[(terremotos_por_magnitude)]
        G3[(terremotos_por_regiao)]
    end

    U & E -->|requests + retry| L
    L -->|Auto Loader| BU & BE
    BU & BE -->|normalização + MERGE| S
    S -->|SQL| G1 & G2 & G3
```

| Camada | O que faz | Técnica principal |
|---|---|---|
| 🥉 **Bronze** | Guarda a resposta da API exatamente como veio, um arquivo por mês | Auto Loader (`cloudFiles`) com `availableNow`, um checkpoint por fonte |
| 🥈 **Silver** | Uma linha por evento, as duas fontes no mesmo contrato, sempre na revisão mais nova | `explode`, normalização por fonte, deduplicação com window function, `MERGE` condicional |
| 🥇 **Gold** | Agregados prontos para análise, sempre separados por fonte | SQL com `count_if`, `FILTER`, window functions e `CREATE OR REPLACE` |

Tudo é governado pelo **Unity Catalog**, no catálogo `sismos`, com schemas `bronze`, `silver` e `gold`.

---

## 🛠️ Tecnologias

| Categoria | Ferramentas |
|---|---|
| Plataforma | Databricks (compute serverless), Unity Catalog, Volumes |
| Processamento | PySpark, Spark SQL, Structured Streaming |
| Armazenamento | Delta Lake (MERGE, Change Data Feed, Time Travel, RESTORE) |
| Ingestão | Auto Loader, Python `requests` |
| Orquestração e deploy | Lakeflow Jobs, Databricks Asset Bundles, Databricks CLI |
| Versionamento | Git, GitHub (fluxo `develop` → `main`) |

---

## ⭐ Destaques técnicos

Alguns problemas reais que encontrei e como resolvi:

### 1. Duas APIs "iguais" com contratos diferentes
USGS e EMSC seguem o mesmo padrão (FDSN), mas divergem em quase tudo: o USGS manda datas em milissegundos e o EMSC
em texto ISO 8601; os campos têm nomes diferentes; a profundidade do EMSC vem com o sinal invertido no GeoJSON; e
o EMSC interpreta `endtime=2025-08-01` como "até o fim do dia 1º", o que **duplicaria eventos entre meses**.

**Solução:** uma configuração por fonte num único dicionário (`FONTES`), janelas de data sempre com hora explícita, e
uma função de normalização por fonte (`normalizar_usgs`, `normalizar_emsc`) que traduz tudo para o mesmo contrato.
Adicionar uma terceira fonte significa adicionar uma entrada e uma função, e não copiar um notebook.

### 2. Extração confiável
- Antes de baixar, consulto o `/count` da API e paro se o mês passar do limite permitido.
- Depois de baixar, confiro se a quantidade de eventos recebida bate com o `/count`, para não gravar uma resposta truncada.
- Repito automaticamente em caso de `429` ou `5xx`, com espera exponencial.
- Um mês com erro não interrompe os demais; no fim, o processo falha listando exatamente quais meses deram problema.

### 3. A armadilha do checkpoint compartilhado
Nos testes, usar o mesmo checkpoint do Auto Loader para as duas fontes causou `LOCATION_OVERLAP`: a consulta de uma
fonte herdou a memória (arquivos já lidos e schema) da outra. Fora do Unity Catalog, esse erro poderia passar sem
aviso e corromper a carga. **Solução:** o caminho do checkpoint é derivado do mesmo `<tópico>/<fonte>` da landing,
então é impossível duas fontes compartilharem um.

### 4. Idempotência e histórico de revisões
Agências sísmicas revisam a magnitude dos eventos depois de publicados. A Silver usa um `MERGE` que só atualiza
quando a revisão que chega é **mais nova** que a gravada:

```sql
MERGE INTO sismos.silver.eventos AS t
USING origem AS s
ON t.fonte = s.fonte AND t.id = s.id
WHEN MATCHED AND s.atualizado_em > t.atualizado_em THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Resultado:
- reprocessar a Bronze inteira **não altera nenhuma linha** (0 linhas afetadas na segunda execução);
- uma versão antiga relida da landing **nunca sobrescreve** uma revisão mais nova;
- com o **Change Data Feed**, cada revisão fica registrada com o valor antes e depois, base para medir quanto a
  primeira estimativa de magnitude erra.

O notebook da Silver inclui uma demonstração disso: simula a revisão do terremoto de Kamchatka (julho/2025) de 8,8
para 8,9, mostra o antes e o depois no Change Data Feed, prova que reprocessar não desfaz a revisão e volta a tabela
ao estado original com `RESTORE`.

### 5. Decisões de modelagem orientadas ao dado
- **Chave composta `(fonte, id)`:** o mesmo terremoto tem IDs diferentes em cada catálogo.
- **A Silver não descarta nada:** explosões de mina e eventos não confirmados ficam na tabela, marcados na coluna
  `tipo`. Quem filtra é a Gold, onde a pergunta de negócio é conhecida.
- **Profundidade negativa é dado válido:** tremores sob montanhas ficam acima do nível do mar. Uma regra
  "profundidade ≥ 0" pareceria óbvia e jogaria fora dado bom.
- **Nunca somar as fontes:** o mesmo evento grande aparece nos dois catálogos. Toda tabela Gold mantém a coluna
  `fonte`.
- **Horários sempre em UTC** na Silver; conversão de fuso fica para a consulta.

---

## 🗂️ Modelo de dados

### Silver · `sismos.silver.eventos`

Tabela com schema explícito, documentada coluna a coluna (os comentários aparecem no Catalog Explorer).

| Coluna | Tipo | Descrição |
|---|---|---|
| `fonte` 🔑 | STRING | `usgs` ou `emsc` |
| `id` 🔑 | STRING | ID do evento no catálogo de origem |
| `evento_em` | TIMESTAMP | Quando o tremor aconteceu (UTC) |
| `atualizado_em` | TIMESTAMP | Última revisão na fonte; decide o `MERGE` |
| `magnitude`, `tipo_magnitude` | DOUBLE, STRING | Magnitude e escala (`mb`, `ml`, `mww`...) |
| `lugar` | STRING | Descrição do local |
| `latitude`, `longitude`, `profundidade_km` | DOUBLE | Localização do hipocentro |
| `tipo` | STRING | `earthquake`, `mining explosion`, `emsc:<código>`... |
| `status`, `tsunami`, `significancia`, `alerta` | vários | Campos exclusivos do USGS (nulos no EMSC) |
| `rede`, `url` | STRING | Rede que publicou e link do evento |
| `_arquivo_origem`, `_atualizado_na_silver` | STRING, TIMESTAMP | Linhagem e auditoria |

### Gold

| Tabela | Grão | Responde |
|---|---|---|
| `terremotos_por_mes` | mês × fonte | **Com que frequência:** total, magnitude média e máxima, quantos ≥ 5 |
| `terremotos_por_magnitude` | grau × fonte | **Com que força:** distribuição e percentual por grau de magnitude |
| `terremotos_por_regiao` | região × fonte | **Onde:** ranking de regiões por terremotos ≥ 5, profundidade média |

---

## 🚀 Orquestração e deploy (Databricks Asset Bundles)

Todo o projeto é declarado como código: o job, as tasks, os parâmetros e os ambientes ficam em YAML, versionados
junto com os notebooks.

```mermaid
flowchart LR
    BU[bronze_usgs] --> SU[silver_usgs]
    BE[bronze_emsc] --> SE[silver_emsc]
    SU --> SE
    SE --> G[gold]
```

- As Bronzes das duas fontes rodam **em paralelo** (cada uma tem landing, tabela e checkpoint próprios).
- As Silvers rodam **em sequência**, porque escrevem na mesma tabela.
- Compute **serverless**: nenhum cluster para configurar ou manter.
- `max_concurrent_runs: 1` impede execuções sobrepostas.
- Dois ambientes: `dev` (recursos com prefixo do usuário e agendamentos pausados) e `prod`.

---

## ▶️ Como executar

**Pré-requisitos:** workspace Databricks com Unity Catalog e serverless (o Free Edition atende) e a
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/) instalada.

```bash
# 1. autenticar no workspace
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse

# 2. validar e implantar o bundle
databricks bundle validate --strict -t dev --profile lakehouse
databricks bundle deploy -t dev --profile lakehouse

# 3. primeira execução: baixa os dados das APIs
databricks bundle run pipeline_terremotos -t dev --profile lakehouse --params extrair=sim,ano=2025

# execuções seguintes, reaproveitando o que já está na landing
databricks bundle run pipeline_terremotos -t dev --profile lakehouse
```

| Parâmetro do job | Padrão | Efeito |
|---|---|---|
| `ano` | `2025` | Ano extraído das APIs |
| `extrair` | `nao` | `sim` chama as APIs; `nao` só carrega o que já está na landing |

---

## 📁 Estrutura do repositório

```
.
├── databricks.yml                    # bundle: nome, variáveis e ambientes (dev/prod)
├── resources/
│   └── lakehouse_sismico.job.yml     # definição do job e das tasks
└── src/
    ├── bronze_ingestao.py            # API → landing → Bronze
    ├── 03_silver.py                  # Bronze → Silver
    └── 04_gold.py                    # Silver → Gold
```

---

## 🔭 Próximos passos

- [ ] Medir **quanto a primeira estimativa erra**, a partir das revisões acumuladas no Change Data Feed.
- [ ] Carga incremental diária, com agendamento do job.
- [ ] Parametrizar o catálogo nos notebooks para isolar de fato `dev` e `prod`.
- [ ] Dashboard AI/BI sobre as tabelas Gold.
- [ ] Testes de qualidade de dados (expectativas) e CI com `bundle validate` a cada pull request.
