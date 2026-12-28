# Câmbio PTAX: pipeline medalhão no Databricks

Pipeline de dados de ponta a ponta que extrai as cotações de câmbio do Banco Central, trata e modela os dados em Delta Lake e responde a perguntas de negócio sobre risco cambial.

Desafio prático do **Fast Track 3, Engenharia de Dados**. Autor: Alex Lourenço.

## Problema de negócio

Uma área de suprimentos (cenário fictício) compra materiais em várias moedas. O custo em reais muda todos os dias, e ela precisa saber:

1. Quais moedas mais encareceram neste ano?
2. Quais moedas têm maior risco cambial?
3. Em que meses o dólar ficou mais caro e mais barato?
4. Em que dia da semana a cotação oscila mais?

## Resultados

Carga de 02/01/2024 a 28/12/2026: **10 moedas e 37.380 boletins**, nenhum rejeitado. As consultas estão no notebook [07_perguntas_negocio](notebooks/07_perguntas_negocio.py).

| Pergunta | Resposta |
|---|---|
| 1. Moedas que mais encareceram em 2026 | Coroa norueguesa (+4,11%), dólar americano (+3,03%) e dólar australiano (+0,26%). As outras sete caíram; a maior queda foi a da coroa sueca (-9,83%) |
| 2. Maior risco cambial em 2026 | Iene, com volatilidade média de 14,26% ao ano, seguido do dólar americano (13,23%). O dólar australiano foi o mais estável (11,60%) |
| 3. Dólar mais barato e mais caro em 2026 | Mais barato em maio (média de R$ 4,98) e mais caro em dezembro (R$ 5,69) |
| 4. Dia da semana com maior oscilação do dólar | Sexta-feira (0,50% entre mínima e máxima do dia). Quarta-feira é o dia mais calmo (0,39%) |

**Valor extremo investigado:** em 26/10/2026 o dólar subiu 9,19% em um dia, de R$ 5,0377 para R$ 5,5007. O valor foi conferido com fontes externas e é real: foi o primeiro dia útil após o segundo turno das eleições. Por isso a volatilidade de 2026 é maior que a de 2025.

## Fonte de dados

API pública **PTAX**, do Banco Central (Olinda), sem chave de acesso.

| Endpoint | Conteúdo | Papel |
|---|---|---|
| `Moedas` | Sigla, nome e tipo de cada moeda | Cadastro |
| `CotacaoMoedaPeriodo` | Boletins de cada dia: abertura, intermediários e fechamento | Eventos |

O cadastro define quais moedas são consultadas no segundo endpoint. A resposta traz os registros aninhados na lista `value`, e a busca é filtrada por moeda, período e página.

## Arquitetura

```mermaid
flowchart LR
    API[API PTAX] -->|JSON| L[Landing<br/>Volume]
    L -->|arquivos novos| B[Bronze<br/>Delta]
    B -->|MERGE| S[Silver<br/>Delta]
    S -->|modelo estrela| G[Gold<br/>Delta]
    G --> Q[Qualidade]
    Q --> D[OPTIMIZE<br/>VACUUM]
    S -.->|reprovados| R[cotacoes_rejeitadas]
```

| Camada | Onde fica | O que acontece |
|---|---|---|
| Landing | `cambio.landing.ptax` (Volume) | JSON original, em `entidade/ano=/mes=/dia=` |
| Bronze | `cambio.bronze` | Uma linha por arquivo, sem regra de negócio, com arquivo de origem, data de ingestão e execução |
| Silver | `cambio.silver` | Desaninhamento, tipagem, regras de qualidade, deduplicação e upsert |
| Gold | `cambio.gold` | Modelo estrela e agregado mensal, com comentários no catálogo |

## Modelo de dados da Gold

```mermaid
erDiagram
    dim_moeda ||--o{ fato_cotacao_diaria : moeda_id
    dim_data  ||--o{ fato_cotacao_diaria : data_id
    dim_moeda ||--o{ agg_cotacao_mensal : moeda_id
    dim_moeda {
        string moeda_id PK
        string nome
        string tipo_moeda
    }
    dim_data {
        int data_id PK
        date data
        string ano_mes
        string nome_dia_semana
    }
    fato_cotacao_diaria {
        int data_id FK
        string moeda_id FK
        decimal cotacao_venda
        double variacao_dia_pct
        double variacao_ano_pct
        double volatilidade_21d_pct
    }
    agg_cotacao_mensal {
        string ano_mes
        string moeda_id FK
        double media_venda
        double variacao_mes_pct
        int ranking_alta
    }
```

O fato tem uma linha por moeda e dia útil, no boletim de fechamento.

## Como executar

Pré-requisito: conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

1. No Databricks, vá em **Workspace → Create → Git folder** e informe a URL deste repositório.
2. Abra `notebooks/00_setup` e execute tudo. Ele testa a conexão com a API e cria o catálogo.
3. Abra `notebooks/08_criar_workflow` e execute tudo. Ele cria o Job `cambio_ptax_medalhao`.
4. Em **Jobs & Pipelines**, abra o Job e clique em **Run now**.
5. Abra `notebooks/07_perguntas_negocio` para ver as respostas.

A primeira execução carrega tudo desde `data_inicio`. As seguintes buscam só os dias recentes.

### Parâmetros

| Parâmetro | Padrão | Uso |
|---|---|---|
| `catalogo` | `cambio` | Catálogo do Unity Catalog |
| `modo_carga` | `incremental` | `incremental` ou `completa` |
| `data_inicio` | `2024-01-01` | Primeiro dia da carga completa |
| `data_referencia` | vazio | Último dia da busca. Vazio = hoje |
| `janela_dias` | `7` | Dias relidos na carga incremental, para capturar correções |
| `moedas` | vazio | Siglas separadas por vírgula. Vazio = todas |

## Workflow

`ingestao → bronze → silver → gold → qualidade → delta_governanca`

A configuração está em [workflow/job_cambio_ptax.json](workflow/job_cambio_ptax.json), com `SEU_EMAIL` no lugar do usuário.

![DAG do Workflow](docs/evidencias/dag.png)

![Execução concluída](docs/evidencias/execucao.png)

**Idempotência:** a segunda execução leu 10 arquivos novos de cotações e terminou com zero linhas inseridas e zero atualizadas na Silver.

![Reexecução sem duplicar dados](docs/evidencias/reexecucao.png)

## Decisões técnicas

| Decisão | Motivo |
|---|---|
| Bronze guarda os valores como texto | Preserva o que a API enviou. Uma conversão errada se corrige sem nova extração |
| Bronze carrega só arquivos ainda não lidos | Reexecutar não duplica dados |
| Janela de 7 dias na carga incremental | Captura correções feitas pelo Banco Central depois da publicação |
| `MERGE` só atualiza linhas que mudaram | Uma reexecução sem novidades não altera nada |
| Reprovados vão para uma tabela própria | Nenhum registro some sem explicação |
| Fechamento como referência do dia | Um dia ainda sem fechamento não entra na Gold |
| Gold recarregada por inteiro | O volume é pequeno, e médias móveis dependem dos dias anteriores |
| Horário sem fuso (`TIMESTAMP_NTZ`) | A API informa o horário de Brasília. Assim ele não é deslocado na leitura |

## Limitações

- Volatilidade e variações descrevem o passado, não preveem o câmbio.
- A Bronze lista todos os arquivos do Volume a cada execução. Com volume muito maior, o Auto Loader seria mais eficiente.
- A Free Edition restringe o acesso à internet. O notebook `00_setup` testa a conexão antes de tudo.
