# Databricks notebook source
# MAGIC %md
# MAGIC # 00. Setup: conectividade e Unity Catalog
# MAGIC Rodar **uma vez**, antes do Workflow.
# MAGIC
# MAGIC 1. Testa se o ambiente alcança a API do Banco Central.
# MAGIC 2. Cria o catálogo, os esquemas e o Volume.
# MAGIC
# MAGIC ```
# MAGIC cambio                 catálogo do projeto
# MAGIC ├── landing.ptax       Volume com os JSON originais
# MAGIC ├── bronze             dado bruto em Delta
# MAGIC ├── silver             dado tratado
# MAGIC └── gold               modelo analítico
# MAGIC ```

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()

# COMMAND ----------

# MAGIC %md ## 1. Conectividade
# MAGIC A Free Edition só libera a saída para uma lista de domínios confiáveis. Se este teste falhar,
# MAGIC a verificação da conta pelo LinkedIn (nas configurações) amplia o acesso à internet.

# COMMAND ----------

cliente = ClienteHTTP(max_tentativas=2)
_, dados = cliente.get(url_moedas(pular=0, tamanho=100))
print(f"API acessível: {len(dados['value'])} moedas disponíveis")
print([m["simbolo"] for m in dados["value"]])

# COMMAND ----------

# MAGIC %md ## 2. Estrutura no Unity Catalog

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo}")
for esquema, descricao in {
    "landing": "Arquivos JSON originais da API",
    "bronze": "Dados brutos em Delta, com colunas de auditoria",
    "silver": "Dados limpos, tipados e sem duplicatas",
    "gold": "Modelo dimensional para análise",
}.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{esquema} COMMENT '{descricao}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.ptax COMMENT 'Respostas da API PTAX'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
