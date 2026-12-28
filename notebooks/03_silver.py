# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Silver: limpeza, qualidade e upsert
# MAGIC
# MAGIC | Tabela | Uma linha é | Chave de negócio |
# MAGIC |---|---|---|
# MAGIC | `silver.moedas` | uma moeda | `moeda` |
# MAGIC | `silver.cotacoes` | um boletim de uma moeda | `moeda` + `data_hora_cotacao` + `tipo_boletim` |
# MAGIC | `silver.cotacoes_rejeitadas` | um registro reprovado, com o motivo | `arquivo_origem` + `posicao` |
# MAGIC
# MAGIC A carga usa `MERGE`: atualiza o que mudou, insere o que é novo e ignora o que está igual.
# MAGIC Numa reexecução sem novidades, as contagens de inseridas e atualizadas ficam em zero.

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

catalogo = ler_catalogo()

# COMMAND ----------

# MAGIC %md ## 1. Tabelas

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.silver.moedas (
        moeda         STRING    COMMENT 'Sigla da moeda',
        nome          STRING    COMMENT 'Nome da moeda',
        tipo_moeda    STRING    COMMENT 'Classificação do Banco Central: A ou B',
        criado_em     TIMESTAMP COMMENT 'Primeira carga da linha',
        atualizado_em TIMESTAMP COMMENT 'Última alteração da linha'
    ) USING DELTA COMMENT 'Cadastro de moedas da PTAX'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.silver.cotacoes (
        moeda             STRING         COMMENT 'Sigla da moeda',
        data_hora_cotacao TIMESTAMP_NTZ  COMMENT 'Data e hora do boletim, horário de Brasília',
        data_cotacao      DATE           COMMENT 'Dia do boletim',
        tipo_boletim      STRING         COMMENT 'ABERTURA, INTERMEDIARIO, FECHAMENTO_INTERBANCARIO ou FECHAMENTO',
        paridade_compra   DECIMAL(18,8)  COMMENT 'Paridade de compra contra o dólar',
        paridade_venda    DECIMAL(18,8)  COMMENT 'Paridade de venda contra o dólar',
        cotacao_compra    DECIMAL(18,8)  COMMENT 'Reais por unidade da moeda, compra',
        cotacao_venda     DECIMAL(18,8)  COMMENT 'Reais por unidade da moeda, venda',
        arquivo_origem    STRING         COMMENT 'JSON de onde veio a versão atual da linha',
        ingerido_em       TIMESTAMP      COMMENT 'Quando esse arquivo entrou na Bronze',
        criado_em         TIMESTAMP      COMMENT 'Primeira carga da linha',
        atualizado_em     TIMESTAMP      COMMENT 'Última alteração da linha'
    ) USING DELTA COMMENT 'Boletins de câmbio da PTAX, tipados e sem duplicatas'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalogo}.silver.cotacoes_rejeitadas (
        arquivo_origem    STRING    COMMENT 'JSON de onde veio o registro',
        posicao           INT       COMMENT 'Posição do registro na lista value',
        moeda             STRING    COMMENT 'Sigla da moeda',
        registro_original STRING    COMMENT 'Registro como veio da API',
        motivo            STRING    COMMENT 'Regra de qualidade que reprovou',
        rejeitado_em      TIMESTAMP COMMENT 'Quando foi reprovado'
    ) USING DELTA COMMENT 'Registros reprovados nas regras de qualidade'
""")

# COMMAND ----------

# MAGIC %md ## 2. Moedas

# COMMAND ----------

mais_recente = Window.partitionBy("moeda").orderBy(F.col("_ingerido_em").desc(), F.col("_arquivo_origem").desc())

moedas = (
    spark.table(f"{catalogo}.bronze.moedas")
    .select(F.explode("value").alias("item"), "_ingerido_em", "_arquivo_origem")
    .select(
        F.upper(F.trim("item.simbolo")).alias("moeda"),
        F.trim("item.nomeFormatado").alias("nome"),
        F.upper(F.trim("item.tipoMoeda")).alias("tipo_moeda"),
        "_ingerido_em", "_arquivo_origem",
    )
    .where("moeda IS NOT NULL AND moeda <> ''")
    .withColumn("ordem", F.row_number().over(mais_recente))
    .where("ordem = 1")
    .select("moeda", "nome", "tipo_moeda")
)
moedas.createOrReplaceTempView("moedas_novas")

executar_merge(f"""
    MERGE INTO {catalogo}.silver.moedas AS destino
    USING moedas_novas AS origem
    ON destino.moeda = origem.moeda
    WHEN MATCHED AND (NOT destino.nome <=> origem.nome OR NOT destino.tipo_moeda <=> origem.tipo_moeda) THEN
        UPDATE SET nome = origem.nome, tipo_moeda = origem.tipo_moeda, atualizado_em = current_timestamp()
    WHEN NOT MATCHED THEN
        INSERT (moeda, nome, tipo_moeda, criado_em, atualizado_em)
        VALUES (origem.moeda, origem.nome, origem.tipo_moeda, current_timestamp(), current_timestamp())
""")

# COMMAND ----------

# MAGIC %md ## 3. Cotações: só o que chegou de novo na Bronze
# MAGIC O corte usa `>=` de propósito: reler o último lote não tem efeito, porque o `MERGE` ignora linhas iguais.

# COMMAND ----------

bronze = spark.sql(f"""
    SELECT * FROM {catalogo}.bronze.cotacoes
    WHERE _ingerido_em >= COALESCE((SELECT MAX(ingerido_em) FROM {catalogo}.silver.cotacoes), TIMESTAMP '1900-01-01')
""")
print(f"Arquivos a processar: {bronze.count()}")

# COMMAND ----------

# MAGIC %md ## 4. Desaninhamento e tipagem
# MAGIC - `posexplode` transforma a lista em linhas e guarda a posição de cada registro.
# MAGIC - A API não repete a moeda dentro do registro; ela vem do nome do arquivo.
# MAGIC - `try_cast` devolve nulo quando o valor é inválido, e a regra de qualidade captura.

# COMMAND ----------

tipados = (
    bronze
    .select("_arquivo_origem", "_ingerido_em", F.posexplode("value").alias("posicao", "item"))
    .select(
        F.regexp_extract("_arquivo_origem", r"cotacoes_([A-Z]{3})_", 1).alias("moeda"),
        F.expr("try_cast(item.dataHoraCotacao AS TIMESTAMP_NTZ)").alias("data_hora_cotacao"),
        F.expr("upper(translate(trim(item.tipoBoletim), 'áéíóúâêôãõçÁÉÍÓÚÂÊÔÃÕÇ', 'aeiouaeoaocAEIOUAEOAOC'))").alias("boletim"),
        F.expr("try_cast(item.paridadeCompra AS DECIMAL(18,8))").alias("paridade_compra"),
        F.expr("try_cast(item.paridadeVenda AS DECIMAL(18,8))").alias("paridade_venda"),
        F.expr("try_cast(item.cotacaoCompra AS DECIMAL(18,8))").alias("cotacao_compra"),
        F.expr("try_cast(item.cotacaoVenda AS DECIMAL(18,8))").alias("cotacao_venda"),
        F.to_json("item").alias("registro_original"),
        F.col("_arquivo_origem").alias("arquivo_origem"),
        F.col("_ingerido_em").alias("ingerido_em"),
        "posicao",
    )
    .withColumn("data_cotacao", F.to_date("data_hora_cotacao"))
    .withColumn("tipo_boletim", F.expr("""
        CASE WHEN boletim = 'FECHAMENTO INTERBANCARIO' THEN 'FECHAMENTO_INTERBANCARIO'
             WHEN boletim LIKE 'FECHAMENTO%'           THEN 'FECHAMENTO'
             WHEN boletim LIKE 'INTERMEDIARIO%'        THEN 'INTERMEDIARIO'
             WHEN boletim LIKE 'ABERTURA%'             THEN 'ABERTURA' END
    """))
)

# COMMAND ----------

# MAGIC %md ## 5. Regras de qualidade
# MAGIC Quem reprova vai para `cotacoes_rejeitadas` com o motivo. Nada é descartado em silêncio.

# COMMAND ----------

avaliados = tipados.withColumn("motivo", F.expr("""
    CASE WHEN moeda = ''                                        THEN 'moeda não identificada'
         WHEN data_hora_cotacao IS NULL                         THEN 'data ausente ou inválida'
         WHEN tipo_boletim IS NULL                              THEN 'tipo de boletim desconhecido'
         WHEN cotacao_compra IS NULL OR cotacao_venda IS NULL   THEN 'cotação ausente ou inválida'
         WHEN cotacao_compra <= 0 OR cotacao_venda <= 0         THEN 'cotação menor ou igual a zero'
         WHEN cotacao_venda < cotacao_compra                    THEN 'venda menor que compra' END
"""))

avaliados.where("motivo IS NOT NULL").createOrReplaceTempView("rejeitadas_novas")
executar_merge(f"""
    MERGE INTO {catalogo}.silver.cotacoes_rejeitadas AS destino
    USING rejeitadas_novas AS origem
    ON destino.arquivo_origem = origem.arquivo_origem AND destino.posicao = origem.posicao
    WHEN NOT MATCHED THEN
        INSERT (arquivo_origem, posicao, moeda, registro_original, motivo, rejeitado_em)
        VALUES (origem.arquivo_origem, origem.posicao, origem.moeda, origem.registro_original, origem.motivo, current_timestamp())
""")

# COMMAND ----------

# MAGIC %md ## 6. Deduplicação e upsert
# MAGIC Se o mesmo boletim aparece em mais de um arquivo, vale o que chegou por último.

# COMMAND ----------

ultima_versao = Window.partitionBy("moeda", "data_hora_cotacao", "tipo_boletim").orderBy(
    F.col("ingerido_em").desc(), F.col("arquivo_origem").desc(), F.col("posicao").desc()
)
(
    avaliados.where("motivo IS NULL")
    .withColumn("ordem", F.row_number().over(ultima_versao))
    .where("ordem = 1")
    .createOrReplaceTempView("cotacoes_novas")
)

executar_merge(f"""
    MERGE INTO {catalogo}.silver.cotacoes AS destino
    USING cotacoes_novas AS origem
    ON  destino.moeda = origem.moeda
    AND destino.data_hora_cotacao = origem.data_hora_cotacao
    AND destino.tipo_boletim = origem.tipo_boletim
    WHEN MATCHED AND (
           NOT destino.cotacao_compra  <=> origem.cotacao_compra
        OR NOT destino.cotacao_venda   <=> origem.cotacao_venda
        OR NOT destino.paridade_compra <=> origem.paridade_compra
        OR NOT destino.paridade_venda  <=> origem.paridade_venda
    ) THEN UPDATE SET
        cotacao_compra = origem.cotacao_compra, cotacao_venda = origem.cotacao_venda,
        paridade_compra = origem.paridade_compra, paridade_venda = origem.paridade_venda,
        arquivo_origem = origem.arquivo_origem, ingerido_em = origem.ingerido_em,
        atualizado_em = current_timestamp()
    WHEN NOT MATCHED THEN
        INSERT (moeda, data_hora_cotacao, data_cotacao, tipo_boletim, paridade_compra, paridade_venda,
                cotacao_compra, cotacao_venda, arquivo_origem, ingerido_em, criado_em, atualizado_em)
        VALUES (origem.moeda, origem.data_hora_cotacao, origem.data_cotacao, origem.tipo_boletim,
                origem.paridade_compra, origem.paridade_venda, origem.cotacao_compra, origem.cotacao_venda,
                origem.arquivo_origem, origem.ingerido_em, current_timestamp(), current_timestamp())
""")

# COMMAND ----------

display(spark.sql(f"""
    SELECT moeda, COUNT(*) AS boletins, MIN(data_cotacao) AS primeiro_dia, MAX(data_cotacao) AS ultimo_dia
    FROM {catalogo}.silver.cotacoes GROUP BY moeda ORDER BY moeda
"""))
