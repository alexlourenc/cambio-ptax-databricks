# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Bronze: Volume → Delta
# MAGIC Uma linha por arquivo JSON, **sem regra de negócio**: a lista `value` continua aninhada, com os nomes
# MAGIC originais dos campos e todos os valores como texto. A tipagem é trabalho da Silver.
# MAGIC
# MAGIC Única adaptação: o campo de controle `@odata.context` vira `odata_context`.

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()
id_execucao = ler_parametro("id_execucao") or "manual"
RAIZ = f"/Volumes/{catalogo}/landing/ptax"

# COMMAND ----------

# MAGIC %md ## 1. Estrutura original de cada entidade

# COMMAND ----------

ENTIDADES = {
    "moedas": "ARRAY<STRUCT<simbolo: STRING, nomeFormatado: STRING, tipoMoeda: STRING>>",
    "cotacoes": (
        "ARRAY<STRUCT<paridadeCompra: STRING, paridadeVenda: STRING, cotacaoCompra: STRING, "
        "cotacaoVenda: STRING, dataHoraCotacao: STRING, tipoBoletim: STRING>>"
    ),
}

# COMMAND ----------

# MAGIC %md ## 2. Carga
# MAGIC Só entram arquivos ainda não carregados, comparando pelo caminho. Rodar de novo não duplica nada.

# COMMAND ----------

for entidade, tipo_value in ENTIDADES.items():
    tabela = f"{catalogo}.bronze.{entidade}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabela} (
            odata_context          STRING    COMMENT 'Campo @odata.context da resposta',
            value                  {tipo_value} COMMENT 'Lista de registros como veio da API',
            _arquivo_origem        STRING    COMMENT 'Caminho do JSON no Volume',
            _arquivo_modificado_em TIMESTAMP COMMENT 'Quando o arquivo foi gravado',
            _ingerido_em           TIMESTAMP COMMENT 'Quando a linha entrou na Bronze',
            _id_execucao           STRING    COMMENT 'Execução que fez a carga'
        ) USING DELTA COMMENT 'Respostas brutas do endpoint de {entidade} da API PTAX'
    """)

    arquivos = ler_json_do_volume(f"{RAIZ}/{entidade}", f"`@odata.context` STRING, value {tipo_value}")
    carregados = spark.table(tabela).select("_arquivo_origem")
    novos = arquivos.join(carregados, on="_arquivo_origem", how="left_anti")

    novos.createOrReplaceTempView(f"novos_{entidade}")
    antes = spark.table(tabela).count()
    spark.sql(f"""
        INSERT INTO {tabela}
        SELECT `@odata.context`, value, _arquivo_origem, _arquivo_modificado_em,
               current_timestamp(), '{re.sub("[^A-Za-z0-9_-]", "", id_execucao)}'
        FROM novos_{entidade}
    """)
    depois = spark.table(tabela).count()
    print(f"{tabela}: {depois - antes} arquivos novos, {depois} no total")

# COMMAND ----------

display(spark.sql(f"""
    SELECT _arquivo_origem, size(value) AS registros, _ingerido_em, _id_execucao
    FROM {catalogo}.bronze.cotacoes ORDER BY _ingerido_em DESC LIMIT 10
"""))
