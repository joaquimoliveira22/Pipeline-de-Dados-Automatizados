# Pipeline de Dados Automatizado — Cripto Monitor

Pipeline automatizado de coleta, transformação e análise de preços de criptomoedas, construído com **n8n Cloud**, **Supabase (PostgreSQL)** e **Python**.

## Arquitetura

```
CoinGecko API
     │
     ▼
n8n Cloud (workflow automatizado)
     │  ├─ Cron Trigger (a cada 30 min)
     │  └─ Webhook (disparo manual)
     │
     ├─→ Transformação (Code Node)
     │      └─ Calcula hash de deduplicação
     │      └─ Formata campos
     │      └─ Avalia threshold de alerta
     │
     ├─→ Deduplicação (IF + Postgres)
     │      └─ Ignora registros já existentes
     │
     ├─→ Supabase PostgreSQL
     │      ├─ tabela: moedas (histórico de preços)
     │      └─ tabela: pipeline_log (log de execuções)
     │
     └─→ Alerta por Email (se variação > threshold)

Python (local) → Análise avançada: médias móveis, anomalias, relatório
```

## Stack

| Componente | Tecnologia | Link |
|---|---|---|
| Orquestração | n8n Cloud (free trial) | [app.n8n.cloud](https://app.n8n.cloud) |
| Banco de dados | Supabase (PostgreSQL) | [supabase.com](https://supabase.com) |
| API de dados | CoinGecko (pública, sem chave) | [coingecko.com/api](https://www.coingecko.com/api/documentation) |
| Análise local | Python 3.11+ | — |

## Moedas Monitoradas

- Bitcoin (BTC)
- Ethereum (ETH)
- Solana (SOL)
- Cardano (ADA)
- Chainlink (LINK)

## Regras de Alerta

| Condição | Ação |
|---|---|
| Variação 24h > +5% | Envia email de alerta (ALTA) |
| Variação 24h < -3% | Envia email de alerta (QUEDA) |

---

## Setup — Passo a Passo

### 1. Supabase (banco de dados)

1. Crie uma conta gratuita em [supabase.com](https://supabase.com)
2. Crie um novo projeto
3. Vá em **SQL Editor > New Query**, cole o conteúdo de [`sql/schema.sql`](sql/schema.sql) e clique em **Run**
4. Vá em **Settings > Database** e anote:
   - **Host** (ex: `db.xxxx.supabase.co`)
   - **Port**: `5432`
   - **User**: `postgres`
   - **Password**: a senha que você definiu ao criar o projeto
   - **Database**: `postgres`

### 2. n8n Cloud — Importar Workflow

1. Acesse [app.n8n.cloud](https://app.n8n.cloud) e faça login no seu free trial
2. No menu lateral, clique em **Workflows**
3. Clique nos três pontos (`...`) > **Import from File**
4. Selecione o arquivo [`n8n/workflow.json`](n8n/workflow.json)
5. O workflow será importado com todos os nós configurados

### 3. n8n Cloud — Configurar Credenciais

#### PostgreSQL (Supabase)

1. Vá em **Credentials > New Credential > PostgreSQL**
2. Preencha com os dados do Supabase:
   - Host: `db.xxxx.supabase.co`
   - Port: `5432`
   - Database: `postgres`
   - User: `postgres`
   - Password: sua senha
   - SSL: **habilitado**
3. Salve como `Supabase PostgreSQL`
4. Em cada nó **Postgres** do workflow, selecione essa credencial

#### Email (Alertas) — opcional

1. Vá em **Credentials > New Credential > SMTP**
2. Para Gmail:
   - Host: `smtp.gmail.com`
   - Port: `465`
   - User: seu email
   - Password: [App Password do Google](https://myaccount.google.com/apppasswords)
3. No nó **Email — Enviar Alerta**, atualize os campos `fromEmail` e `toEmail`

### 4. Ativar o Workflow

1. Abra o workflow importado
2. No nó **Cron**, confirme o intervalo (padrão: 30 minutos)
3. Clique no toggle **Active** no canto superior direito
4. Para testar manualmente: clique em **Test Workflow**

---

## Python — Análise Local (opcional)

O script `python/transform.py` se conecta ao Supabase e gera um relatório com:
- Últimos preços de cada moeda
- Alertas ativos
- Variação no período
- Médias móveis (MM7 e MM30)
- Detecção de anomalias (desvio padrão)
- Log das execuções do pipeline

### Instalação

```bash
cd python
pip install -r requirements.txt
cp .env.example .env
```

Edite o arquivo `.env` com suas credenciais do Supabase:

```env
SUPABASE_HOST=db.xxxx.supabase.co
SUPABASE_PORT=5432
SUPABASE_USER=postgres
SUPABASE_PASSWORD=sua_senha
SUPABASE_DB=postgres
ALERT_THRESHOLD_UP=5
ALERT_THRESHOLD_DOWN=3
```

### Uso

```bash
# Relatório dos últimos 7 dias (padrão)
python transform.py

# Relatório dos últimos 30 dias
python transform.py 30
```

O relatório é impresso no terminal e exportado em `output/relatorio_YYYYMMDD_HHMMSS.csv` e `.json`.

---

## Estrutura do Banco de Dados

### Tabela `moedas`

| Coluna | Tipo | Descrição |
|---|---|---|
| `id` | BIGSERIAL | Chave primária |
| `coin_id` | VARCHAR | ID da moeda (ex: `bitcoin`) |
| `nome` | VARCHAR | Nome completo |
| `simbolo` | VARCHAR | Símbolo (ex: `BTC`) |
| `preco_usd` | NUMERIC | Preço em USD |
| `market_cap` | NUMERIC | Capitalização de mercado |
| `variacao_24h` | NUMERIC | Variação percentual 24h |
| `volume_24h` | NUMERIC | Volume negociado 24h |
| `data_coleta` | TIMESTAMPTZ | Momento da coleta |
| `hash_dedup` | VARCHAR | Hash único para deduplicação |

### Tabela `pipeline_log`

| Coluna | Tipo | Descrição |
|---|---|---|
| `id` | BIGSERIAL | Chave primária |
| `executado_em` | TIMESTAMPTZ | Momento da execução |
| `moedas_coletadas` | INTEGER | Total de moedas processadas |
| `moedas_novas` | INTEGER | Registros novos inseridos |
| `status` | VARCHAR | `sucesso` ou `erro` |
| `mensagem` | TEXT | Detalhe da execução |

---

## Diferenciais do Projeto

- **Deduplicação por hash** — evita registros duplicados mesmo se o cron disparar em overlap
- **Log estruturado** — cada execução é registrada na tabela `pipeline_log`
- **Webhook de disparo manual** — além do cron agendado
- **Retry automático** — 3 tentativas com backoff no nó HTTP
- **Alertas inteligentes** — dispara email apenas quando a variação excede os thresholds configurados
- **Análise avançada em Python** — médias móveis e detecção de anomalias via desvio padrão
- **Views SQL** — `vw_ultimos_precos` e `vw_resumo_24h` para consultas rápidas

---

## Tecnologias

`n8n` · `PostgreSQL` · `Supabase` · `Python` · `pandas` · `CoinGecko API` · `REST APIs`
