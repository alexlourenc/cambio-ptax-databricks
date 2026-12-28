# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Ingestão: API PTAX → Volume
# MAGIC Consulta dois endpoints relacionados e salva cada resposta **exatamente como veio**.
# MAGIC
# MAGIC | Endpoint | Entidade | Papel |
# MAGIC |---|---|---|
# MAGIC | `Moedas` | `moedas` | Cadastro (dimensão) |
# MAGIC | `CotacaoMoedaPeriodo` | `cotacoes` | Boletins diários (eventos) |
# MAGIC
# MAGIC O cadastro define quais moedas serão consultadas no segundo endpoint.
# MAGIC
# MAGIC **Destino:** `/Volumes/<catalogo>/landing/ptax/<entidade>/ano=AAAA/mes=MM/dia=DD/`

# COMMAND ----------

# MAGIC %run ./_comum/funcoes

# COMMAND ----------

# MAGIC %md ## 1. Parâmetros
# MAGIC - `modo_carga`: `incremental` busca do último dia carregado em diante; `completa` busca tudo desde `data_inicio`.
# MAGIC - `janela_dias`: quantos dias voltar na carga incremental, para capturar correções do Banco Central.
# MAGIC - `data_referencia`: último dia da busca. Vazio = hoje.
# MAGIC - `moedas`: siglas separadas por vírgula. Vazio = todas.

# COMMAND ----------

catalogo = ler_catalogo()
modo_carga = ler_parametro("modo_carga", "incremental").lower()
data_inicio = ler_data(ler_parametro("data_inicio", "2024-01-01"), date(2024, 1, 1))
janela_dias = int(ler_parametro("janela_dias", "7"))
tamanho_pagina = int(ler_parametro("tamanho_pagina", "500"))
filtro_moedas = {m.strip().upper() for m in ler_parametro("moedas").split(",") if m.strip()}

agora = datetime.now(FUSO)
data_referencia = ler_data(ler_parametro("data_referencia"), agora.date())
id_execucao = agora.strftime("%Y%m%dT%H%M%S")

if modo_carga not in ("incremental", "completa"):
    raise ValueError("modo_carga deve ser 'incremental' ou 'completa'")
if tamanho_pagina < 1 or janela_dias < 0:
    raise ValueError("tamanho_pagina deve ser maior que 0 e janela_dias não pode ser negativo")

RAIZ = f"/Volumes/{catalogo}/landing/ptax"
print(f"Execução {id_execucao} | modo {modo_carga} | até {data_referencia}")

# COMMAND ----------

# MAGIC %md ## 2. Gravação no Volume

# COMMAND ----------

import os


def salvar(entidade: str, nome: str, corpo: bytes) -> str:
    pasta = f"{RAIZ}/{entidade}/ano={agora:%Y}/mes={agora:%m}/dia={agora:%d}"
    os.makedirs(pasta, exist_ok=True)
    caminho = f"{pasta}/{nome}_{id_execucao}.json"
    with open(caminho, "wb") as arquivo:
        arquivo.write(corpo)
    return caminho

# COMMAND ----------

# MAGIC %md ## 3. Cadastro de moedas

# COMMAND ----------

cliente = ClienteHTTP()
siglas = []
for pagina, corpo, registros in percorrer_paginas(cliente, url_moedas, tamanho_pagina):
    salvar("moedas", f"moedas_p{pagina:03d}", corpo)
    siglas += [r["simbolo"] for r in registros]

desconhecidas = filtro_moedas - set(siglas)
if desconhecidas:
    raise ValueError(f"Moedas que não existem na API: {sorted(desconhecidas)}")
siglas = sorted(filtro_moedas or siglas)
print(f"{len(siglas)} moedas: {siglas}")

# COMMAND ----------

# MAGIC %md ## 4. De onde continuar
# MAGIC Cada moeda tem seu próprio ponto de partida. Uma moeda nova, ou que falhou antes, começa de onde precisa.

# COMMAND ----------

ultimo_dia = {}
if modo_carga == "incremental" and spark.catalog.tableExists(f"{catalogo}.silver.cotacoes"):
    linhas = spark.sql(f"SELECT moeda, MAX(data_cotacao) AS dia FROM {catalogo}.silver.cotacoes GROUP BY moeda").collect()
    ultimo_dia = {linha["moeda"]: linha["dia"] for linha in linhas}


def inicio_da_busca(moeda: str) -> date:
    if moeda not in ultimo_dia:
        return data_inicio
    return max(data_inicio, ultimo_dia[moeda] - timedelta(days=janela_dias))

# COMMAND ----------

# MAGIC %md ## 5. Cotações por moeda, ano e página

# COMMAND ----------

arquivos = total = 0
for moeda in siglas:
    lidos = 0
    for inicio, fim in dividir_por_ano(inicio_da_busca(moeda), data_referencia):
        montar_url = lambda pular, tamanho: url_cotacoes(moeda, inicio, fim, pular, tamanho)
        for pagina, corpo, registros in percorrer_paginas(cliente, montar_url, tamanho_pagina):
            salvar("cotacoes", f"cotacoes_{moeda}_{inicio:%Y%m%d}_{fim:%Y%m%d}_p{pagina:03d}", corpo)
            arquivos += 1
            lidos += len(registros)
    total += lidos
    print(f"{moeda}: {lidos} boletins desde {inicio_da_busca(moeda)}")

print(f"\n{total} boletins em {arquivos} arquivos | {cliente.chamadas} chamadas, {cliente.retentativas} novas tentativas")

# COMMAND ----------

# MAGIC %md ## 6. Repasse para a próxima tarefa
# MAGIC A Bronze grava este identificador em cada linha, o que liga o registro à execução que o trouxe.

# COMMAND ----------

dbutils.jobs.taskValues.set(key="id_execucao", value=id_execucao)
