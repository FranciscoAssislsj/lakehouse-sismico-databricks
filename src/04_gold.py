# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · da Silver para a primeira resposta
# MAGIC
# MAGIC **Lakehouse Sísmico · aula 3 de 4**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `sismos.silver.eventos` · as duas fontes |
# MAGIC | **Sai** | `sismos.gold.terremotos_por_mes` · 1 linha por mês **e por fonte** |
# MAGIC | **Filtro** | só `tipo = 'earthquake'`: aqui a pergunta é sobre terremoto |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
# MAGIC
# MAGIC A pergunta da resseguradora: **onde o chão treme, com que força, com que frequência, e quanto a primeira
# MAGIC estimativa erra.** Em aula sai a frequência. **Com que força** e **onde** são o desafio 3, num notebook só de SQL.
# MAGIC A quarta precisa do Change Data Feed acumulando revisões, e fica para a aula 4.
# MAGIC
# MAGIC Por que recalcular inteira, se na Bronze e na Silver a gente fez de tudo para não reprocessar? Porque a Gold é
# MAGIC **pequena** (dezenas de linhas) e **derivada**: tudo o que ela tem dá para refazer a partir da Silver. Na
# MAGIC Bronze, o `overwrite` jogaria fora o histórico. Aqui, não há o que perder. E o Delta guarda as versões anteriores
# MAGIC mesmo assim.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS sismos;
# MAGIC CREATE SCHEMA  IF NOT EXISTS sismos.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Com que frequência: terremotos por mês e por fonte
# MAGIC A `fonte` entra no `GROUP BY` e vira coluna da Gold. Somar USGS com EMSC daria um número sem sentido: o mesmo
# MAGIC terremoto grande está nos dois catálogos e seria contado duas vezes. A Gold mostra as duas visões lado a lado,
# MAGIC e quem lê escolhe.
# MAGIC
# MAGIC `count_if` conta as linhas em que a condição é verdadeira: dá várias contagens numa passada só.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
# MAGIC COMMENT 'Terremotos de magnitude >= 2,5 por mês (UTC) e por fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT CAST(date_trunc('MONTH', evento_em) AS DATE) AS mes,
# MAGIC        fonte,
# MAGIC        count(*)                                    AS terremotos,
# MAGIC        round(avg(magnitude), 2)                    AS magnitude_media,
# MAGIC        max(magnitude)                              AS magnitude_max,
# MAGIC        count_if(magnitude >= 5)                    AS m5_ou_mais
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mes, fonte;
# MAGIC
# MAGIC SELECT * FROM sismos.gold.terremotos_por_mes ORDER BY mes, fonte;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · As duas fontes lado a lado
# MAGIC A Gold tem uma linha por mês e fonte, o formato certo para guardar. Para **ler**, um analista quer as fontes em
# MAGIC colunas. `FILTER (WHERE ...)` faz isso sem `PIVOT`: cada agregação olha só as linhas da sua fonte.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT mes,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'usgs') AS usgs_m5,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'emsc') AS emsc_m5
# MAGIC FROM sismos.gold.terremotos_por_mes
# MAGIC GROUP BY mes
# MAGIC ORDER BY mes

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT s.fonte,
# MAGIC        s.na_silver,
# MAGIC        g.na_gold,
# MAGIC        s.na_silver = g.na_gold AS bate
# MAGIC FROM (SELECT fonte, count(*) AS na_silver FROM sismos.silver.eventos
# MAGIC       WHERE tipo = 'earthquake' GROUP BY fonte) AS s
# MAGIC JOIN (SELECT fonte, sum(terremotos) AS na_gold FROM sismos.gold.terremotos_por_mes
# MAGIC       GROUP BY fonte) AS g
# MAGIC   ON s.fonte = g.fonte
# MAGIC ORDER BY s.fonte

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
# MAGIC COMMENT 'Terremotos por grau inteiro de magnitude e por fonte. O grau 2 começa em 2,5 (filtro da extração). pct_da_fonte soma 100 em cada fonte'
# MAGIC AS
# MAGIC SELECT fonte,
# MAGIC        CAST(floor(magnitude) AS INT)                                        AS grau,
# MAGIC        count(*)                                                             AS terremotos,
# MAGIC        round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 1)   AS pct_da_fonte
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY fonte, grau;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
# MAGIC COMMENT 'Terremotos por região e por fonte. USGS: fim do texto place. EMSC: fim da região Flinn-Engdahl. Ordenar por m5_ou_mais: abaixo de 5 a contagem mede onde há sismógrafo'
# MAGIC AS
# MAGIC WITH com_regiao AS (
# MAGIC   SELECT *,
# MAGIC          CASE fonte
# MAGIC            WHEN 'usgs' THEN trim(regexp_replace(
# MAGIC                               regexp_replace(element_at(split(lugar, ', '), -1), ' Earthquake$', ''),
# MAGIC                               '^[0-9]{4} ', ''))
# MAGIC            WHEN 'emsc' THEN initcap(trim(element_at(split(lugar, ', '), -1)))
# MAGIC          END AS regiao
# MAGIC   FROM sismos.silver.eventos
# MAGIC   WHERE tipo = 'earthquake'
# MAGIC )
# MAGIC SELECT fonte,
# MAGIC        regiao,
# MAGIC        count_if(magnitude >= 5)         AS m5_ou_mais,
# MAGIC        count(*)                         AS terremotos,
# MAGIC        max(magnitude)                   AS magnitude_max,
# MAGIC        round(avg(profundidade_km), 1)   AS profundidade_media_km
# MAGIC FROM com_regiao
# MAGIC GROUP BY ALL
# MAGIC ORDER BY fonte, m5_ou_mais DESC, terremotos DESC;
# MAGIC
# MAGIC SELECT * FROM (
# MAGIC   SELECT *, row_number() OVER (PARTITION BY fonte ORDER BY m5_ou_mais DESC, terremotos DESC) AS posicao
# MAGIC   FROM sismos.gold.terremotos_por_regiao
# MAGIC )
# MAGIC WHERE posicao <= 5
# MAGIC ORDER BY fonte, posicao;