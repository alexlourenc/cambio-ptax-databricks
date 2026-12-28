# Databricks notebook source
# MAGIC %md
# MAGIC # 04. Gold: modelo estrela
# MAGIC **Cenário:** uma área de suprimentos compra em várias moedas e precisa entender o risco cambial.
# MAGIC
# MAGIC | Tabela | Uma linha é |
# MAGIC |---|---|
# MAGIC | `dim_moeda` | uma moeda |
# MAGIC | `dim_data` | um dia do calendário |
# MAGIC | `fato_cotacao_diaria` | uma moeda em um dia útil, pelo boletim de fechamento |
# MAGIC | `agg_cotacao_mensal` | uma moeda em um mês |
# MAGIC
# MAGIC As tabelas são criadas uma vez, com comentários, e recarregadas com `INSERT OVERWRITE`:
# MAGIC o conteúdo é trocado por inteiro, e os comentários e o histórico permanecem.

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()

# COMMAND ----------

# MAGIC %md ## 1. Dimensão moeda

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.gold.dim_moeda (
        moeda_id   STRING COMMENT 'Sigla da moeda (chave)',
        nome       STRING COMMENT 'Nome da moeda',
        tipo_moeda STRING COMMENT 'Classificação do Banco Central',
        paridade   STRING COMMENT 'Como a paridade contra o dólar é expressa'
    ) USING DELTA COMMENT 'Dimensão de moedas. Uma linha por moeda.'
""")
spark.sql(f"""
    INSERT OVERWRITE {catalogo}.gold.dim_moeda
    SELECT moeda, nome, tipo_moeda,
           CASE tipo_moeda WHEN 'A' THEN 'Moeda por dólar' WHEN 'B' THEN 'Dólar por moeda' ELSE 'Não informada' END
    FROM {catalogo}.silver.moedas
""")

# COMMAND ----------

# MAGIC %md ## 2. Dimensão data
# MAGIC Calendário completo, do primeiro ao último ano com cotação.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.gold.dim_data (
        data_id         INT     COMMENT 'Data no formato AAAAMMDD (chave)',
        data            DATE    COMMENT 'Data',
        ano             INT     COMMENT 'Ano',
        trimestre       INT     COMMENT 'Trimestre, de 1 a 4',
        mes             INT     COMMENT 'Mês, de 1 a 12',
        nome_mes        STRING  COMMENT 'Nome do mês',
        ano_mes         STRING  COMMENT 'Ano e mês no formato AAAA-MM',
        dia_semana      INT     COMMENT 'Dia da semana: 1 = domingo, 7 = sábado',
        nome_dia_semana STRING  COMMENT 'Nome do dia da semana',
        fim_de_semana   BOOLEAN COMMENT 'Verdadeiro para sábado e domingo'
    ) USING DELTA COMMENT 'Dimensão calendário. Uma linha por dia.'
""")
spark.sql(f"""
    INSERT OVERWRITE {catalogo}.gold.dim_data
    WITH limites AS (
        SELECT make_date(year(MIN(data_cotacao)), 1, 1) AS inicio, make_date(year(MAX(data_cotacao)), 12, 31) AS fim
        FROM {catalogo}.silver.cotacoes
    ), dias AS (
        SELECT explode(sequence(inicio, fim, INTERVAL 1 DAY)) AS data FROM limites
    )
    SELECT CAST(date_format(data, 'yyyyMMdd') AS INT), data, year(data), quarter(data), month(data),
           element_at(array('janeiro','fevereiro','março','abril','maio','junho','julho','agosto',
                            'setembro','outubro','novembro','dezembro'), month(data)),
           date_format(data, 'yyyy-MM'), dayofweek(data),
           element_at(array('domingo','segunda','terça','quarta','quinta','sexta','sábado'), dayofweek(data)),
           dayofweek(data) IN (1, 7)
    FROM dias
""")

# COMMAND ----------

# MAGIC %md ## 3. Fato: cotação diária
# MAGIC - **Fechamento** é a referência do dia. Um dia sem fechamento publicado ainda não entra.
# MAGIC - **Variação do dia** compara com o dia útil anterior da mesma moeda.
# MAGIC - **Acumulado no ano** compara com o último fechamento do ano anterior. No primeiro ano da série, com o primeiro fechamento.
# MAGIC - **Volatilidade** é o desvio-padrão dos retornos de 21 dias úteis, anualizado (× √252).

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.gold.fato_cotacao_diaria (
        data_id                INT           COMMENT 'Chave para dim_data',
        moeda_id               STRING        COMMENT 'Chave para dim_moeda',
        cotacao_compra         DECIMAL(18,8) COMMENT 'Reais por unidade, compra no fechamento',
        cotacao_venda          DECIMAL(18,8) COMMENT 'Reais por unidade, venda no fechamento',
        minima_dia             DECIMAL(18,8) COMMENT 'Menor cotação de venda entre os boletins do dia',
        maxima_dia             DECIMAL(18,8) COMMENT 'Maior cotação de venda entre os boletins do dia',
        qtd_boletins           INT           COMMENT 'Boletins publicados no dia',
        spread_pct             DOUBLE        COMMENT 'Diferença entre venda e compra, em % da compra',
        amplitude_dia_pct      DOUBLE        COMMENT 'Diferença entre máxima e mínima do dia, em % da mínima',
        variacao_dia_pct       DOUBLE        COMMENT 'Variação sobre o dia útil anterior, em %',
        variacao_ano_pct       DOUBLE        COMMENT 'Variação acumulada no ano, em %',
        media_movel_21d        DOUBLE        COMMENT 'Média da cotação de venda nos últimos 21 dias úteis',
        volatilidade_21d_pct   DOUBLE        COMMENT 'Volatilidade anualizada de 21 dias úteis, em %'
    ) USING DELTA COMMENT 'Fato de câmbio. Uma linha por moeda e dia útil, no boletim de fechamento.'
""")
spark.sql(f"""
    INSERT OVERWRITE {catalogo}.gold.fato_cotacao_diaria
    WITH boletins AS (
        SELECT *,
               MIN(cotacao_venda) OVER (PARTITION BY moeda, data_cotacao) AS minima_dia,
               MAX(cotacao_venda) OVER (PARTITION BY moeda, data_cotacao) AS maxima_dia,
               COUNT(*)           OVER (PARTITION BY moeda, data_cotacao) AS qtd_boletins
        FROM {catalogo}.silver.cotacoes
    ), fechamento AS (
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY moeda, data_cotacao ORDER BY data_hora_cotacao DESC) AS ordem
            FROM boletins WHERE tipo_boletim = 'FECHAMENTO'
        ) WHERE ordem = 1
    ), com_anterior AS (
        SELECT *, year(data_cotacao) AS ano, CAST(cotacao_venda AS DOUBLE) AS venda,
               CAST(LAG(cotacao_venda) OVER (PARTITION BY moeda ORDER BY data_cotacao) AS DOUBLE) AS venda_anterior
        FROM fechamento
    ), com_base AS (
        SELECT *,
               COALESCE(FIRST_VALUE(venda_anterior) OVER (PARTITION BY moeda, ano ORDER BY data_cotacao),
                        FIRST_VALUE(venda)          OVER (PARTITION BY moeda, ano ORDER BY data_cotacao)) AS base_ano,
               AVG(venda) OVER ultimos_21 AS media_21,
               STDDEV_SAMP(ln(venda / venda_anterior)) OVER ultimos_21 AS desvio_21,
               COUNT(venda_anterior) OVER ultimos_21 AS retornos_21
        FROM com_anterior
        WINDOW ultimos_21 AS (PARTITION BY moeda ORDER BY data_cotacao ROWS BETWEEN 20 PRECEDING AND CURRENT ROW)
    )
    SELECT CAST(date_format(data_cotacao, 'yyyyMMdd') AS INT), moeda, cotacao_compra, cotacao_venda,
           minima_dia, maxima_dia, CAST(qtd_boletins AS INT),
           CAST((cotacao_venda - cotacao_compra) / cotacao_compra * 100 AS DOUBLE),
           CAST((maxima_dia - minima_dia) / minima_dia * 100 AS DOUBLE),
           (venda / venda_anterior - 1) * 100,
           (venda / base_ano - 1) * 100,
           media_21,
           CASE WHEN retornos_21 = 21 THEN desvio_21 * sqrt(252) * 100 END
    FROM com_base
""")

# COMMAND ----------

# MAGIC %md ## 4. Agregado mensal
# MAGIC O ranking ordena as moedas pela alta no mês: 1 = a que mais encareceu.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.gold.agg_cotacao_mensal (
        ano_mes           STRING COMMENT 'Ano e mês no formato AAAA-MM',
        moeda_id          STRING COMMENT 'Chave para dim_moeda',
        dias_uteis        INT    COMMENT 'Dias com fechamento no mês',
        media_venda       DOUBLE COMMENT 'Média da cotação de venda no mês',
        minima_venda      DOUBLE COMMENT 'Menor fechamento do mês',
        maxima_venda      DOUBLE COMMENT 'Maior fechamento do mês',
        fechamento_mes    DOUBLE COMMENT 'Último fechamento do mês',
        variacao_mes_pct  DOUBLE COMMENT 'Variação sobre o fechamento do mês anterior, em %',
        ranking_alta      INT    COMMENT 'Posição da moeda na alta do mês (1 = maior alta)'
    ) USING DELTA COMMENT 'Câmbio por mês. Uma linha por moeda e mês.'
""")
spark.sql(f"""
    INSERT OVERWRITE {catalogo}.gold.agg_cotacao_mensal
    WITH mensal AS (
        SELECT d.ano_mes, f.moeda_id, CAST(COUNT(*) AS INT) AS dias_uteis,
               AVG(CAST(f.cotacao_venda AS DOUBLE)) AS media_venda,
               MIN(CAST(f.cotacao_venda AS DOUBLE)) AS minima_venda,
               MAX(CAST(f.cotacao_venda AS DOUBLE)) AS maxima_venda,
               MAX_BY(CAST(f.cotacao_venda AS DOUBLE), f.data_id) AS fechamento_mes
        FROM {catalogo}.gold.fato_cotacao_diaria f
        JOIN {catalogo}.gold.dim_data d ON d.data_id = f.data_id
        GROUP BY d.ano_mes, f.moeda_id
    ), variacao AS (
        SELECT *, (fechamento_mes / LAG(fechamento_mes) OVER (PARTITION BY moeda_id ORDER BY ano_mes) - 1) * 100 AS variacao_mes_pct
        FROM mensal
    )
    SELECT ano_mes, moeda_id, dias_uteis, media_venda, minima_venda, maxima_venda, fechamento_mes, variacao_mes_pct,
           CASE WHEN variacao_mes_pct IS NOT NULL
                THEN CAST(RANK() OVER (PARTITION BY ano_mes ORDER BY variacao_mes_pct DESC NULLS LAST) AS INT) END
    FROM variacao
""")

# COMMAND ----------

for tabela in ("dim_moeda", "dim_data", "fato_cotacao_diaria", "agg_cotacao_mensal"):
    print(f"{tabela}: {spark.table(f'{catalogo}.gold.{tabela}').count()} linhas")
