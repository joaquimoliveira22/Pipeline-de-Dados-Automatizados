-- ============================================================
-- Pipeline de Dados Automatizado — Cripto Monitor
-- Rodar no Supabase: SQL Editor > New Query > Run
-- ============================================================

-- Extensao para gerar UUIDs
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ------------------------------------------------------------
-- Tabela principal: historico de precos
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS moedas (
    id             BIGSERIAL PRIMARY KEY,
    coin_id        VARCHAR(50)    NOT NULL,
    nome           VARCHAR(100)   NOT NULL,
    simbolo        VARCHAR(20)    NOT NULL,
    preco_usd      NUMERIC(20, 8) NOT NULL,
    market_cap     NUMERIC(30, 2),
    variacao_24h   NUMERIC(10, 4),
    volume_24h     NUMERIC(30, 2),
    data_coleta    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    hash_dedup     VARCHAR(64)    NOT NULL UNIQUE
);

-- Indice para consultas por moeda e tempo
CREATE INDEX IF NOT EXISTS idx_moedas_coin_data ON moedas (coin_id, data_coleta DESC);
CREATE INDEX IF NOT EXISTS idx_moedas_data_coleta ON moedas (data_coleta DESC);

-- ------------------------------------------------------------
-- Tabela de log de execucoes do pipeline
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_log (
    id                 BIGSERIAL PRIMARY KEY,
    executado_em       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    moedas_coletadas   INTEGER      NOT NULL DEFAULT 0,
    moedas_novas       INTEGER      NOT NULL DEFAULT 0,
    status             VARCHAR(20)  NOT NULL DEFAULT 'sucesso',
    mensagem           TEXT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_log_executado_em ON pipeline_log (executado_em DESC);

-- ------------------------------------------------------------
-- View: ultimos precos por moeda (conveniente para consultas)
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW vw_ultimos_precos AS
SELECT DISTINCT ON (coin_id)
    coin_id,
    nome,
    simbolo,
    preco_usd,
    market_cap,
    variacao_24h,
    volume_24h,
    data_coleta
FROM moedas
ORDER BY coin_id, data_coleta DESC;

-- ------------------------------------------------------------
-- View: resumo das ultimas 24h (para dashboard/relatorio)
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW vw_resumo_24h AS
SELECT
    coin_id,
    nome,
    simbolo,
    COUNT(*)                             AS total_coletas,
    ROUND(AVG(preco_usd)::NUMERIC, 4)    AS preco_medio,
    ROUND(MIN(preco_usd)::NUMERIC, 4)    AS preco_minimo,
    ROUND(MAX(preco_usd)::NUMERIC, 4)    AS preco_maximo,
    ROUND(AVG(variacao_24h)::NUMERIC, 4) AS variacao_media,
    MAX(data_coleta)                     AS ultima_coleta
FROM moedas
WHERE data_coleta >= NOW() - INTERVAL '24 hours'
GROUP BY coin_id, nome, simbolo
ORDER BY coin_id;
