# Databricks notebook source
# MAGIC %md
# MAGIC # Funções comuns
# MAGIC Código reaproveitado por todos os notebooks, carregado com `%run ./_comum/funcoes`.
# MAGIC
# MAGIC | Bloco | O que faz |
# MAGIC |---|---|
# MAGIC | 1. Parâmetros | Lê e valida os widgets |
# MAGIC | 2. Cliente HTTP | Chama a API com intervalo mínimo e novas tentativas |
# MAGIC | 3. API PTAX | Monta as URLs e percorre as páginas |
# MAGIC | 4. Delta | Leitura do Volume e execução do MERGE |

# COMMAND ----------

import re
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests

FUSO = ZoneInfo("America/Sao_Paulo")

# COMMAND ----------

# MAGIC %md ## 1. Parâmetros

# COMMAND ----------

def ler_parametro(nome: str, padrao: str = "") -> str:
    """Cria o widget (se não existir) e devolve o valor sem espaços nas pontas."""
    dbutils.widgets.text(nome, padrao)
    return dbutils.widgets.get(nome).strip()


def ler_catalogo() -> str:
    """Nome do catálogo. Vai direto para o SQL, então só aceita letras, números e _."""
    catalogo = ler_parametro("catalogo", "cambio")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalogo):
        raise ValueError(f"Nome de catálogo inválido: {catalogo!r}")
    return catalogo


def ler_data(texto: str, padrao: date) -> date:
    """Converte AAAA-MM-DD em data. Vazio devolve o padrão."""
    return date.fromisoformat(texto) if texto else padrao

# COMMAND ----------

# MAGIC %md ## 2. Cliente HTTP resiliente

# COMMAND ----------

class ErroAPI(Exception):
    """Falha definitiva: erro que não adianta repetir ou tentativas esgotadas."""


class ClienteHTTP:
    """GET com intervalo mínimo entre chamadas, timeout e novas tentativas."""

    # 429 = muitas requisições; 5xx = problema temporário no servidor
    STATUS_TEMPORARIOS = {429, 500, 502, 503, 504}

    def __init__(self, intervalo_s=0.3, max_tentativas=5, espera_base_s=1.0, timeout_s=60, sessao=None):
        self.intervalo_s = intervalo_s
        self.max_tentativas = max_tentativas
        self.espera_base_s = espera_base_s
        self.timeout_s = timeout_s
        self.sessao = sessao or requests.Session()
        self.chamadas = 0
        self.retentativas = 0

    def get(self, url: str) -> tuple[bytes, dict]:
        """Devolve o corpo original (bytes) e o JSON já interpretado."""
        motivo = ""
        for tentativa in range(1, self.max_tentativas + 1):
            time.sleep(self.intervalo_s)
            self.chamadas += 1
            espera = self.espera_base_s * 2 ** (tentativa - 1)  # 1s, 2s, 4s, 8s...
            try:
                resposta = self.sessao.get(url, timeout=self.timeout_s)
            except (requests.ConnectionError, requests.Timeout) as erro:
                motivo = type(erro).__name__
            else:
                if resposta.status_code == 200:
                    try:
                        return resposta.content, resposta.json()
                    except ValueError:
                        motivo = "resposta 200 sem JSON válido"
                elif resposta.status_code in self.STATUS_TEMPORARIOS:
                    motivo = f"HTTP {resposta.status_code}"
                    pedido = resposta.headers.get("Retry-After", "")
                    if pedido.isdigit():
                        espera = float(pedido)  # o servidor disse quanto esperar
                else:
                    # 400, 403, 404...: repetir a mesma chamada não resolve
                    raise ErroAPI(f"HTTP {resposta.status_code} em {url}: {resposta.text[:200]}")
            if tentativa < self.max_tentativas:
                self.retentativas += 1
                print(f"  {motivo}; tentativa {tentativa}/{self.max_tentativas}, aguardando {espera:.0f}s")
                time.sleep(espera)
        raise ErroAPI(f"Falhou após {self.max_tentativas} tentativas ({motivo}): {url}")

# COMMAND ----------

# MAGIC %md ## 3. API PTAX (Banco Central, Olinda)

# COMMAND ----------

URL_PTAX = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata"


def url_moedas(pular: int, tamanho: int) -> str:
    return f"{URL_PTAX}/Moedas?$top={tamanho}&$skip={pular}&$orderby=simbolo&$format=json"


def url_cotacoes(moeda: str, inicio: date, fim: date, pular: int, tamanho: int) -> str:
    # A API espera as datas no formato MM-DD-AAAA
    return (
        f"{URL_PTAX}/CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
        f"?@moeda='{moeda}'&@dataInicial='{inicio:%m-%d-%Y}'&@dataFinalCotacao='{fim:%m-%d-%Y}'"
        f"&$top={tamanho}&$skip={pular}&$orderby=dataHoraCotacao&$format=json"
    )


def percorrer_paginas(cliente: ClienteHTTP, montar_url, tamanho: int):
    """Entrega (número da página, corpo original, lista de registros) até a API acabar."""
    pagina = 1
    while True:
        corpo, dados = cliente.get(montar_url((pagina - 1) * tamanho, tamanho))
        registros = dados.get("value")
        if not isinstance(registros, list):
            raise ErroAPI(f"Resposta sem a lista 'value': {str(dados)[:200]}")
        if registros:
            yield pagina, corpo, registros
        if len(registros) < tamanho:  # página incompleta = última página
            return
        pagina += 1


def dividir_por_ano(inicio: date, fim: date):
    """Quebra o período em blocos de no máximo um ano civil."""
    while inicio <= fim:
        fim_bloco = min(date(inicio.year, 12, 31), fim)
        yield inicio, fim_bloco
        inicio = fim_bloco + timedelta(days=1)

# COMMAND ----------

# MAGIC %md ## 4. Delta

# COMMAND ----------

def ler_json_do_volume(pasta: str, esquema: str):
    """Lê todos os JSON da pasta, com o caminho e a data de modificação de cada arquivo."""
    return (
        spark.read.schema(esquema)
        .option("multiLine", True)            # cada arquivo é um único documento JSON
        .option("recursiveFileLookup", True)  # entra nas subpastas ano/mês/dia
        .json(pasta)
        .selectExpr(
            "*",
            "_metadata.file_path AS _arquivo_origem",
            "_metadata.file_modification_time AS _arquivo_modificado_em",
        )
    )


def executar_merge(sql: str) -> None:
    """Executa um MERGE e mostra quantas linhas foram inseridas e atualizadas."""
    r = spark.sql(sql).collect()[0].asDict()
    print(f"Inseridas: {r['num_inserted_rows']} | Atualizadas: {r['num_updated_rows']}")
