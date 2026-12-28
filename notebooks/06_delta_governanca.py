# Databricks notebook source
# MAGIC %md
# MAGIC # 06. Delta Lake e governança
# MAGIC 1. Histórico de transações
# MAGIC 2. Time Travel depois de uma atualização
# MAGIC 3. Otimização e retenção de arquivos
# MAGIC 4. Documentação no catálogo

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()

# COMMAND ----------

# MAGIC %md ## 1. Histórico
# MAGIC Cada gravação gera uma versão, com a operação, o horário e, em `operationMetrics`, as linhas afetadas.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {catalogo}.silver.cotacoes"))

# COMMAND ----------

# MAGIC %md ## 2. Time Travel
# MAGIC A demonstração usa uma **cópia** pequena, para não alterar o dado real:
# MAGIC copia o dólar, aplica um erro de propósito, compara as versões e restaura.

# COMMAND ----------

demo = f"{catalogo}.silver.demo_time_travel"


def versao_atual() -> int:
    return spark.sql(f"DESCRIBE HISTORY {demo} LIMIT 1").collect()[0]["version"]


spark.sql(f"""
    CREATE OR REPLACE TABLE {demo} USING DELTA COMMENT 'Cópia usada só para demonstrar o Time Travel'
    AS SELECT moeda, data_hora_cotacao, cotacao_venda FROM {catalogo}.silver.cotacoes WHERE moeda = 'USD'
""")
versao_correta = versao_atual()

spark.sql(f"UPDATE {demo} SET cotacao_venda = cotacao_venda * 10")
print(f"Versão correta: {versao_correta} | versão com erro: {versao_atual()}")

# COMMAND ----------

comparacao = spark.sql(f"""
    SELECT 'antes do erro' AS momento, MAX(cotacao_venda) AS maior_cotacao FROM {demo} VERSION AS OF {versao_correta}
    UNION ALL
    SELECT 'depois do erro', MAX(cotacao_venda) FROM {demo}
""")
display(comparacao)

# COMMAND ----------

spark.sql(f"RESTORE TABLE {demo} TO VERSION AS OF {versao_correta}")
display(spark.sql(f"SELECT MAX(cotacao_venda) AS maior_cotacao_restaurada FROM {demo}"))

# COMMAND ----------

# MAGIC %md ## 3. Otimização e retenção
# MAGIC - `OPTIMIZE` junta arquivos pequenos. `ZORDER` aproxima os dados das colunas mais filtradas.
# MAGIC - `VACUUM` apaga arquivos que nenhuma versão recente usa. O padrão mantém 7 dias, que é também
# MAGIC   o limite prático do Time Travel depois da limpeza.

# COMMAND ----------

for tabela, colunas in {
    "silver.cotacoes": "moeda, data_cotacao",
    "gold.fato_cotacao_diaria": "moeda_id, data_id",
    "gold.agg_cotacao_mensal": "moeda_id, ano_mes",
}.items():
    metricas = spark.sql(f"OPTIMIZE {catalogo}.{tabela} ZORDER BY ({colunas})").collect()[0]["metrics"]
    spark.sql(f"VACUUM {catalogo}.{tabela}")
    print(f"{tabela}: {metricas['numFilesRemoved']} arquivos viraram {metricas['numFilesAdded']}")

# COMMAND ----------

# MAGIC %md ## 4. Documentação no catálogo
# MAGIC Os comentários são criados junto com as tabelas, no notebook 04.

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_name, column_name, full_data_type, comment
    FROM {catalogo}.information_schema.columns
    WHERE table_schema = 'gold' ORDER BY table_name, ordinal_position
"""))
