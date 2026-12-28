# Databricks notebook source
# MAGIC %md
# MAGIC # 05. Verificações de qualidade
# MAGIC Cada verificação conta os registros **errados**, então o esperado é sempre zero.
# MAGIC Se alguma falhar, a tarefa falha e o Workflow avisa.

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

catalogo = ler_catalogo()
S, G = f"{catalogo}.silver", f"{catalogo}.gold"

# COMMAND ----------

VERIFICACOES = {
    "Silver tem dados": f"SELECT IF(COUNT(*) = 0, 1, 0) FROM {S}.cotacoes",
    "Silver sem boletim duplicado": f"""
        SELECT COUNT(*) FROM (SELECT 1 FROM {S}.cotacoes
        GROUP BY moeda, data_hora_cotacao, tipo_boletim HAVING COUNT(*) > 1)""",
    "Toda cotação tem moeda no cadastro": f"SELECT COUNT(*) FROM {S}.cotacoes c LEFT ANTI JOIN {S}.moedas m ON m.moeda = c.moeda",
    "Rejeições abaixo de 1% do total": f"""
        SELECT IF((SELECT COUNT(*) FROM {S}.cotacoes_rejeitadas) > 0.01 * (SELECT COUNT(*) FROM {S}.cotacoes), 1, 0)""",
    "Fato sem moeda e dia repetidos": f"""
        SELECT COUNT(*) FROM (SELECT 1 FROM {G}.fato_cotacao_diaria GROUP BY data_id, moeda_id HAVING COUNT(*) > 1)""",
    "Todo fato encontra a data": f"SELECT COUNT(*) FROM {G}.fato_cotacao_diaria f LEFT ANTI JOIN {G}.dim_data d ON d.data_id = f.data_id",
    "Todo fato encontra a moeda": f"SELECT COUNT(*) FROM {G}.fato_cotacao_diaria f LEFT ANTI JOIN {G}.dim_moeda m ON m.moeda_id = f.moeda_id",
    "Todo fechamento da Silver está no fato": f"""
        SELECT ABS((SELECT COUNT(DISTINCT moeda, data_cotacao) FROM {S}.cotacoes WHERE tipo_boletim = 'FECHAMENTO')
                 - (SELECT COUNT(*) FROM {G}.fato_cotacao_diaria))""",
    "Fechamento entre a mínima e a máxima do dia": f"""
        SELECT COUNT(*) FROM {G}.fato_cotacao_diaria WHERE cotacao_venda NOT BETWEEN minima_dia AND maxima_dia""",
}

# COMMAND ----------

resultados = [(nome, int(spark.sql(sql).collect()[0][0])) for nome, sql in VERIFICACOES.items()]
for nome, erros in resultados:
    print(f"{'OK   ' if erros == 0 else 'FALHA'} {nome}" + (f" ({erros})" if erros else ""))

falhas = [nome for nome, erros in resultados if erros]
if falhas:
    raise Exception(f"{len(falhas)} verificação(ões) falharam: {falhas}")
