"""
ShopFlow - Script de Monitoramento e DataOps
Simula checagens de qualidade, alertas e relatório de saúde do pipeline.

Autor: Winicius César — estudo de caso acadêmico (ShopFlow é uma empresa fictícia)
Módulo: DataOps / Monitoramento (Apache Airflow task simulada)
"""

import json
import random
from datetime import datetime, timedelta

print("=" * 60)
print("  SHOPFLOW — MONITORAMENTO DO PIPELINE (DataOps)")
print(f"  Execução: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print("=" * 60)

# ─────────────────────────────────────────────
#  SIMULAÇÃO DE MÉTRICAS DO PIPELINE
# ─────────────────────────────────────────────
execucoes_recentes = [
    {"dag": "ingestao_mysql_pedidos",    "status": "success", "duracao_s": 42,  "registros": 3247, "ts": "06:00"},
    {"dag": "ingestao_csv_estoque",      "status": "success", "duracao_s": 18,  "registros": 312,  "ts": "06:05"},
    {"dag": "ingestao_api_google_ads",   "status": "success", "duracao_s": 31,  "registros": 87,   "ts": "06:10"},
    {"dag": "ingestao_api_meta_ads",     "status": "failed",  "duracao_s": 5,   "registros": 0,    "ts": "06:15"},
    {"dag": "transformacao_dbt_silver",  "status": "success", "duracao_s": 124, "registros": 3559, "ts": "06:20"},
    {"dag": "transformacao_dbt_gold",    "status": "success", "duracao_s": 89,  "registros": 3559, "ts": "06:35"},
    {"dag": "validacao_great_expectations","status":"success","duracao_s": 22,  "registros": None, "ts": "06:45"},
]

# ─────────────────────────────────────────────
#  1. STATUS GERAL DO PIPELINE
# ─────────────────────────────────────────────
print("\n[STATUS] Execuções do dia — 07:00 hs:")
print(f"  {'DAG':<35} {'STATUS':<10} {'DURAÇÃO':<12} {'REGISTROS'}")
print("  " + "-" * 68)
total_falhas = 0
for ex in execucoes_recentes:
    status_icon = "✅" if ex["status"] == "success" else "❌"
    regs = str(ex["registros"]) if ex["registros"] is not None else "N/A"
    print(f"  {status_icon} {ex['dag']:<33} {ex['status']:<10} {str(ex['duracao_s'])+'s':<12} {regs}")
    if ex["status"] == "failed":
        total_falhas += 1

# ─────────────────────────────────────────────
#  2. CHECKS DE QUALIDADE (Great Expectations)
# ─────────────────────────────────────────────
print("\n[QUALIDADE] Resultados dos testes de dados:")

checks = [
    ("fato_vendas.receita_total",       "não nulo",           True,  "100% preenchido"),
    ("fato_vendas.produto_key",         "referência válida",  True,  "100% match dim_produto"),
    ("fato_vendas.quantidade",          "valor positivo",     True,  "min=1, max=3"),
    ("dim_produto.sku",                 "único (PK)",         True,  "5 SKUs distintos"),
    ("fato_marketing.cac",              "< R$ 500",           False, "3 campanhas com CAC > R$500"),
    ("stg_pedidos.data_pedido",         "dentro do range",    True,  "2025-05-01 a 2025-06-14"),
    ("ingestao_api_meta_ads",           "conexão ativa",      False, "Timeout na API — token expirado?"),
]

falhas_qualidade = 0
for campo, check, passou, detalhe in checks:
    icon = "✅" if passou else "⚠️ "
    if not passou:
        falhas_qualidade += 1
    print(f"  {icon} {campo:<38} [{check}] → {detalhe}")

# ─────────────────────────────────────────────
#  3. ALERTAS GERADOS
# ─────────────────────────────────────────────
print("\n[ALERTAS] Notificações geradas pelo sistema:")

alertas = []
if total_falhas > 0:
    alertas.append({
        "nivel": "CRITICO",
        "mensagem": "DAG ingestao_api_meta_ads falhou — dados de marketing incompletos",
        "acao": "Verificar token OAuth Meta Ads — possível expiração",
        "canal": "Slack #alertas-dados + Email: engenharia@shopflow.com.br"
    })
if falhas_qualidade > 0:
    alertas.append({
        "nivel": "AVISO",
        "mensagem": f"{falhas_qualidade} check(s) de qualidade falharam",
        "acao": "Revisar campanhas com CAC elevado e re-executar ingestão Meta Ads",
        "canal": "Slack #dados-qualidade"
    })

for alerta in alertas:
    nivel_icon = "🔴" if alerta["nivel"] == "CRITICO" else "🟡"
    print(f"\n  {nivel_icon} [{alerta['nivel']}] {alerta['mensagem']}")
    print(f"     Ação: {alerta['acao']}")
    print(f"     Enviado para: {alerta['canal']}")

if not alertas:
    print("  🟢 Nenhum alerta crítico — pipeline saudável.")

# ─────────────────────────────────────────────
#  4. MÉTRICAS DE SLA
# ─────────────────────────────────────────────
print("\n[SLA] Indicadores de performance do pipeline:")
sla_meta_minutos = 90
inicio = datetime.strptime("06:00", "%H:%M")
fim_real = datetime.strptime("06:47", "%H:%M")
duracao_real = int((fim_real - inicio).seconds / 60)
sla_ok = duracao_real <= sla_meta_minutos

print(f"  Meta SLA:        {sla_meta_minutos} minutos")
print(f"  Duração real:    {duracao_real} minutos")
print(f"  Status SLA:      {'✅ DENTRO DO SLA' if sla_ok else '❌ SLA VIOLADO'}")
print(f"  Dados frescos:   06:47 hs (disponíveis para dashboards)")
print(f"  Latência total:  {duracao_real} min (vs 48-72h no modelo anterior)")

# ─────────────────────────────────────────────
#  5. SUMÁRIO EXECUTIVO
# ─────────────────────────────────────────────
saude_geral = "DEGRADADO" if total_falhas > 0 else "SAUDÁVEL"
print(f"\n{'=' * 60}")
print(f"  SAÚDE DO PIPELINE: {saude_geral}")
print(f"  DAGs executadas:   {len(execucoes_recentes)}")
print(f"  Falhas:            {total_falhas}")
print(f"  Warnings:          {falhas_qualidade}")
print(f"  SLA:               {'OK' if sla_ok else 'VIOLADO'}")
print(f"{'=' * 60}\n")
