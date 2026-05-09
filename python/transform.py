"""
Pipeline Cripto Monitor — Analise Local
Conecta ao Supabase, calcula medias moveis, detecta anomalias e gera relatorio.

Uso:
    pip install -r requirements.txt
    cp .env.example .env   # preencher com credenciais do Supabase
    python transform.py
"""

import os
import json
import math
from datetime import datetime, timezone
from pathlib import Path

import ssl

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from tabulate import tabulate

load_dotenv(dotenv_path=Path(__file__).parent.parent / ".env")

# ─── Configuracao ────────────────────────────────────────────────────────────

_HOST     = os.getenv("SUPABASE_HOST", "")
_PORT     = int(os.getenv("SUPABASE_PORT", 5432))
_USER     = os.getenv("SUPABASE_USER", "postgres")
_PASSWORD = os.getenv("SUPABASE_PASSWORD", "")
_DB       = os.getenv("SUPABASE_DB", "postgres")

# pg8000 e puro Python — sem DLLs, funciona em qualquer Windows
_ENGINE_URL = (
    f"postgresql+pg8000://{_USER}:{_PASSWORD}@{_HOST}:{_PORT}/{_DB}"
)

ALERT_THRESHOLD_UP   = float(os.getenv("ALERT_THRESHOLD_UP",   5))
ALERT_THRESHOLD_DOWN = float(os.getenv("ALERT_THRESHOLD_DOWN", 3))

OUTPUT_DIR = Path(__file__).parent.parent / "output"
OUTPUT_DIR.mkdir(exist_ok=True)


# ─── Conexao ─────────────────────────────────────────────────────────────────

def get_engine():
    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE
    return create_engine(
        _ENGINE_URL,
        connect_args={"ssl_context": ssl_ctx},
        pool_pre_ping=True,
    )


# ─── Coleta de dados ─────────────────────────────────────────────────────────

def fetch_historico(dias: int = 7) -> pd.DataFrame:
    """Retorna historico dos ultimos N dias."""
    query = text("""
        SELECT coin_id, nome, simbolo, preco_usd, market_cap,
               variacao_24h, volume_24h, data_coleta
        FROM moedas
        WHERE data_coleta >= NOW() - CAST(:dias || ' days' AS INTERVAL)
        ORDER BY coin_id, data_coleta ASC
    """)
    with get_engine().connect() as conn:
        df = pd.read_sql_query(query, conn, params={"dias": dias}, parse_dates=["data_coleta"])
    return df


def fetch_ultimos_precos() -> pd.DataFrame:
    """Retorna o ultimo preco registrado de cada moeda."""
    query = text("SELECT * FROM vw_ultimos_precos ORDER BY coin_id")
    with get_engine().connect() as conn:
        df = pd.read_sql_query(query, conn, parse_dates=["data_coleta"])
    return df


def fetch_pipeline_log(limite: int = 20) -> pd.DataFrame:
    """Retorna as ultimas execucoes do pipeline."""
    query = text("""
        SELECT executado_em, moedas_coletadas, moedas_novas, status, mensagem
        FROM pipeline_log
        ORDER BY executado_em DESC
        LIMIT :limite
    """)
    with get_engine().connect() as conn:
        df = pd.read_sql_query(query, conn, params={"limite": limite}, parse_dates=["executado_em"])
    return df


# ─── Analise ─────────────────────────────────────────────────────────────────

def calcular_medias_moveis(df: pd.DataFrame) -> pd.DataFrame:
    """Calcula media movel de 7 e 30 periodos por moeda."""
    resultado = []
    for coin_id, grupo in df.groupby("coin_id"):
        grupo = grupo.sort_values("data_coleta").copy()
        grupo["mm_7"]  = grupo["preco_usd"].rolling(window=7,  min_periods=1).mean()
        grupo["mm_30"] = grupo["preco_usd"].rolling(window=30, min_periods=1).mean()
        resultado.append(grupo)
    return pd.concat(resultado, ignore_index=True) if resultado else df


def detectar_anomalias(df: pd.DataFrame, desvios: float = 2.0) -> pd.DataFrame:
    """
    Marca registros onde o preco desvia mais de N desvios-padrao
    da media da moeda no periodo analisado.
    """
    resultado = []
    for coin_id, grupo in df.groupby("coin_id"):
        grupo = grupo.copy()
        media = grupo["preco_usd"].mean()
        std   = grupo["preco_usd"].std()
        if std == 0 or math.isnan(std):
            grupo["anomalia"] = False
        else:
            grupo["anomalia"] = abs(grupo["preco_usd"] - media) > (desvios * std)
        resultado.append(grupo)
    return pd.concat(resultado, ignore_index=True) if resultado else df


def calcular_variacao_periodo(df: pd.DataFrame) -> pd.DataFrame:
    """Calcula variacao % entre o primeiro e o ultimo preco de cada moeda no periodo."""
    rows = []
    for coin_id, grupo in df.groupby("coin_id"):
        grupo = grupo.sort_values("data_coleta")
        preco_inicial = grupo["preco_usd"].iloc[0]
        preco_final   = grupo["preco_usd"].iloc[-1]
        variacao_pct  = ((preco_final - preco_inicial) / preco_inicial) * 100 if preco_inicial else 0
        rows.append({
            "coin_id":        coin_id,
            "nome":           grupo["nome"].iloc[0],
            "simbolo":        grupo["simbolo"].iloc[0],
            "preco_inicial":  round(preco_inicial, 4),
            "preco_final":    round(preco_final, 4),
            "variacao_pct":   round(variacao_pct, 2),
            "total_coletas":  len(grupo),
            "anomalias":      int(grupo["anomalia"].sum()) if "anomalia" in grupo.columns else 0,
        })
    return pd.DataFrame(rows)


# ─── Alertas ─────────────────────────────────────────────────────────────────

def verificar_alertas(df_ultimos: pd.DataFrame) -> list[dict]:
    """Retorna lista de alertas baseados nos ultimos precos."""
    alertas = []
    for _, row in df_ultimos.iterrows():
        var = float(row["variacao_24h"] or 0)
        if var > ALERT_THRESHOLD_UP:
            alertas.append({
                "moeda":    f"{row['nome']} ({row['simbolo']})",
                "tipo":     "ALTA",
                "variacao": f"+{var:.2f}%",
                "preco":    f"${row['preco_usd']:,.4f}",
            })
        elif var < -ALERT_THRESHOLD_DOWN:
            alertas.append({
                "moeda":    f"{row['nome']} ({row['simbolo']})",
                "tipo":     "QUEDA",
                "variacao": f"{var:.2f}%",
                "preco":    f"${row['preco_usd']:,.4f}",
            })
    return alertas


# ─── Relatorio ───────────────────────────────────────────────────────────────

def gerar_relatorio(dias: int = 7):
    print(f"\n{'='*60}")
    print(f"  PIPELINE CRIPTO MONITOR — Relatorio")
    print(f"  Gerado em: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    print(f"  Periodo analisado: ultimos {dias} dias")
    print(f"{'='*60}\n")

    # 1. Ultimos precos
    print("[ ULTIMOS PRECOS ]\n")
    df_ultimos = fetch_ultimos_precos()
    if df_ultimos.empty:
        print("  Nenhum dado encontrado. Execute o workflow no n8n primeiro.\n")
        return
    print(tabulate(
        df_ultimos[["nome", "simbolo", "preco_usd", "variacao_24h", "data_coleta"]],
        headers=["Moeda", "Simbolo", "Preco (USD)", "Variacao 24h (%)", "Ultima Coleta"],
        floatfmt=".4f",
        showindex=False,
        tablefmt="rounded_outline",
    ))

    # 2. Alertas
    alertas = verificar_alertas(df_ultimos)
    print(f"\n[ ALERTAS ATIVOS ({len(alertas)}) ]\n")
    if alertas:
        print(tabulate(alertas, headers="keys", tablefmt="rounded_outline", showindex=False))
    else:
        print("  Nenhum alerta no momento.\n")

    # 3. Analise do periodo
    print(f"\n[ VARIACAO NO PERIODO — {dias} DIAS ]\n")
    df_hist = fetch_historico(dias)
    if not df_hist.empty:
        df_hist = detectar_anomalias(df_hist)
        df_periodo = calcular_variacao_periodo(df_hist)
        print(tabulate(
            df_periodo,
            headers=["Moeda", "Simbolo", "Preco Inicial", "Preco Final", "Variacao %", "Coletas", "Anomalias"],
            floatfmt=".2f",
            showindex=False,
            tablefmt="rounded_outline",
        ))

        # 4. Medias moveis (ultimos registros)
        print(f"\n[ MEDIAS MOVEIS (MM7 / MM30) — ultimos registros ]\n")
        df_mm = calcular_medias_moveis(df_hist)
        df_mm_ultimo = (
            df_mm.sort_values("data_coleta")
            .groupby("coin_id")
            .tail(1)[["nome", "simbolo", "preco_usd", "mm_7", "mm_30"]]
        )
        print(tabulate(
            df_mm_ultimo,
            headers=["Moeda", "Simbolo", "Preco Atual", "MM7", "MM30"],
            floatfmt=".4f",
            showindex=False,
            tablefmt="rounded_outline",
        ))

        # Anomalias detectadas
        anomalias = df_hist[df_hist["anomalia"] == True][
            ["nome", "simbolo", "preco_usd", "data_coleta"]
        ]
        print(f"\n[ ANOMALIAS DETECTADAS (+/- 2 desvios-padrao): {len(anomalias)} ]\n")
        if not anomalias.empty:
            print(tabulate(anomalias, headers=["Moeda", "Simbolo", "Preco", "Data"], showindex=False, tablefmt="rounded_outline"))
        else:
            print("  Nenhuma anomalia detectada no periodo.\n")

    # 5. Log do pipeline
    print(f"\n[ ULTIMAS EXECUCOES DO PIPELINE ]\n")
    df_log = fetch_pipeline_log(10)
    if not df_log.empty:
        print(tabulate(
            df_log[["executado_em", "moedas_coletadas", "moedas_novas", "status"]],
            headers=["Executado em", "Coletadas", "Novas", "Status"],
            showindex=False,
            tablefmt="rounded_outline",
        ))

    # 6. Exportar CSV e JSON
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = OUTPUT_DIR / f"relatorio_{ts}.csv"
    json_path = OUTPUT_DIR / f"relatorio_{ts}.json"

    if not df_hist.empty:
        df_hist.drop(columns=["anomalia"], errors="ignore").to_csv(csv_path, index=False)
        df_hist.drop(columns=["anomalia"], errors="ignore").to_json(json_path, orient="records", date_format="iso", indent=2)
        print(f"\n[ EXPORTADO ]\n  CSV:  {csv_path}\n  JSON: {json_path}\n")

    print(f"{'='*60}\n")


# ─── Entrypoint ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    dias = int(sys.argv[1]) if len(sys.argv) > 1 else 7

    if not _HOST:
        print("\nERRO: Credenciais do Supabase nao configuradas.")
        print("Crie um arquivo .env na raiz do projeto com base no .env.example\n")
        sys.exit(1)

    gerar_relatorio(dias=dias)
