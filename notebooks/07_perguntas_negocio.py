# Databricks notebook source
# MAGIC %md
# MAGIC # 07. Perguntas de negócio
# MAGIC Quatro perguntas da área de suprimentos, respondidas em SQL sobre a Gold.

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()
spark.sql(f"USE CATALOG {catalogo}")

# COMMAND ----------

# MAGIC %md ## 1. Quais moedas mais encareceram neste ano?
# MAGIC Mostra em quais moedas o custo de compra subiu mais.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT m.nome, f.moeda_id, d.data AS ate, ROUND(f.cotacao_venda, 4) AS cotacao, ROUND(f.variacao_ano_pct, 2) AS variacao_ano_pct,
# MAGIC        RANK() OVER (ORDER BY f.variacao_ano_pct DESC) AS posicao
# MAGIC FROM gold.fato_cotacao_diaria f
# MAGIC JOIN gold.dim_moeda m ON m.moeda_id = f.moeda_id
# MAGIC JOIN gold.dim_data d ON d.data_id = f.data_id
# MAGIC WHERE f.data_id = (SELECT MAX(data_id) FROM gold.fato_cotacao_diaria)
# MAGIC ORDER BY posicao

# COMMAND ----------

# MAGIC %md ## 2. Quais moedas têm maior risco cambial?
# MAGIC Quanto maior a volatilidade, mais incerto o custo de um contrato naquela moeda.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT m.nome, d.ano, ROUND(AVG(f.volatilidade_21d_pct), 2) AS volatilidade_media_pct,
# MAGIC        ROUND(MAX(ABS(f.variacao_dia_pct)), 2) AS maior_oscilacao_dia_pct
# MAGIC FROM gold.fato_cotacao_diaria f
# MAGIC JOIN gold.dim_moeda m ON m.moeda_id = f.moeda_id
# MAGIC JOIN gold.dim_data d ON d.data_id = f.data_id
# MAGIC GROUP BY m.nome, d.ano
# MAGIC ORDER BY d.ano DESC, volatilidade_media_pct DESC

# COMMAND ----------

# MAGIC %md ## 3. Em que meses o dólar ficou mais caro e mais barato?
# MAGIC Compara cada mês com a média do próprio ano. Valor negativo = mês mais barato que a média.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_mes, ROUND(media_venda, 4) AS media_mes, ROUND(variacao_mes_pct, 2) AS variacao_mes_pct,
# MAGIC        ROUND((media_venda / AVG(media_venda) OVER (PARTITION BY LEFT(ano_mes, 4)) - 1) * 100, 2) AS diferenca_media_ano_pct
# MAGIC FROM gold.agg_cotacao_mensal
# MAGIC WHERE moeda_id = 'USD'
# MAGIC ORDER BY ano_mes

# COMMAND ----------

# MAGIC %md ## 4. Em que dia da semana a cotação oscila mais?
# MAGIC Ajuda a escolher quando evitar o fechamento de câmbio.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT d.nome_dia_semana, COUNT(DISTINCT f.data_id) AS dias, ROUND(AVG(f.amplitude_dia_pct), 3) AS amplitude_media_pct,
# MAGIC        ROUND(AVG(ABS(f.variacao_dia_pct)), 3) AS variacao_media_absoluta_pct
# MAGIC FROM gold.fato_cotacao_diaria f
# MAGIC JOIN gold.dim_data d ON d.data_id = f.data_id
# MAGIC WHERE f.moeda_id = 'USD'
# MAGIC GROUP BY d.dia_semana, d.nome_dia_semana
# MAGIC ORDER BY d.dia_semana
