"""
ShopFlow - Script de Ingestão e Validação de CSV de Estoque
Simula a etapa de Extract + validação (ETL leve) antes do carregamento no Data Lake.

Autor: Winicius César — estudo de caso acadêmico (ShopFlow é uma empresa fictícia)
Camada: Bronze (Raw) → Silver (Curado)
"""

import pandas as pd
import os
import json
import hashlib
from datetime import datetime

# ─────────────────────────────────────────────
#  DADOS SIMULADOS (substitui leitura de arquivo real)
# ─────────────────────────────────────────────
dados_brutos = {
    "sku": ["SKU-001", "SKU-002", "SKU-003", "SKU-004", "SKU-005",
            "SKU-006", "SKU-007", None, "SKU-009", "SKU-010"],
    "produto": ["Notebook Dell i5", "Mouse Logitech MX", "Teclado Mecânico", "Monitor 24''",
                "Webcam HD 1080p", "Headset Gamer", "SSD 1TB", "Cabo HDMI 2m",
                "Hub USB-C 7-em-1", "Mousepad XL"],
    "quantidade_estoque": [45, 120, 8, 30, 0, 15, 22, -5, 67, 200],
    "preco_custo": [2800.00, 350.00, 420.00, 1100.00, 180.00,
                   250.00, 380.00, 35.00, 210.00, 55.00],
    "fornecedor": ["Dell BR", "Logitech", "Keychron", "LG", "Logitech",
                  "HyperX", "Kingston", "Genérico", "Anker", "Razer"],
    "ultima_atualizacao": ["2025-06-10", "2025-06-10", "2025-06-09", "2025-06-10", "2025-06-10",
                           "2025-06-08", "2025-06-10", "2025-06-10", "2025-06-10", "2025-05-15"],
    "cpf_responsavel": ["123.456.789-00"] * 10,  # dado sensível - será mascarado
}

# ─────────────────────────────────────────────
#  1. CARREGAMENTO
# ─────────────────────────────────────────────
print("=" * 60)
print("  SHOPFLOW — PIPELINE DE INGESTÃO DE ESTOQUE")
print("=" * 60)

df_raw = pd.DataFrame(dados_brutos)
print(f"\n[INGESTÃO] {len(df_raw)} registros carregados da fonte CSV.")
print(f"[INGESTÃO] Colunas: {list(df_raw.columns)}")

# ─────────────────────────────────────────────
#  2. VALIDAÇÕES DE QUALIDADE (Great Expectations simulado)
# ─────────────────────────────────────────────
print("\n[VALIDAÇÃO] Executando checks de qualidade...")

erros = []
alertas = []

# Check 1: SKU não pode ser nulo
nulos_sku = df_raw["sku"].isnull().sum()
if nulos_sku > 0:
    erros.append(f"ERRO: {nulos_sku} registro(s) com SKU nulo — registros rejeitados.")

# Check 2: Quantidade não pode ser negativa
negativos = (df_raw["quantidade_estoque"] < 0).sum()
if negativos > 0:
    alertas.append(f"ALERTA: {negativos} registro(s) com estoque negativo — será zerado.")

# Check 3: Estoque zerado (possível ruptura)
zerados = (df_raw["quantidade_estoque"] == 0).sum()
if zerados > 0:
    alertas.append(f"ALERTA: {zerados} produto(s) com estoque ZERO — possível ruptura!")

# Check 4: Data de atualização muito antiga (> 30 dias)
hoje = datetime.now()
df_raw["ultima_atualizacao"] = pd.to_datetime(df_raw["ultima_atualizacao"])
antigos = (hoje - df_raw["ultima_atualizacao"]).dt.days > 30
qtd_antigos = antigos.sum()
if qtd_antigos > 0:
    alertas.append(f"ALERTA: {qtd_antigos} registro(s) com dados desatualizados (>30 dias).")

for e in erros:
    print(f"  ❌ {e}")
for a in alertas:
    print(f"  ⚠️  {a}")

if not erros and not alertas:
    print("  ✅ Todos os checks passaram!")

# ─────────────────────────────────────────────
#  3. TRANSFORMAÇÕES (Bronze → Silver)
# ─────────────────────────────────────────────
print("\n[TRANSFORMAÇÃO] Aplicando limpeza e padronização...")

df_silver = df_raw.copy()

# Remover registros com SKU nulo
df_silver = df_silver[df_silver["sku"].notna()].copy()

# Corrigir estoque negativo → 0
df_silver["quantidade_estoque"] = df_silver["quantidade_estoque"].clip(lower=0)

# Padronizar SKU em maiúsculo
df_silver["sku"] = df_silver["sku"].str.upper().str.strip()

# LGPD: Mascarar CPF do responsável (pseudonimização com SHA-256)
def mascara_cpf(cpf):
    if pd.isna(cpf):
        return None
    return "sha256:" + hashlib.sha256(str(cpf).encode()).hexdigest()[:16]

df_silver["cpf_responsavel_hash"] = df_silver["cpf_responsavel"].apply(mascara_cpf)
df_silver = df_silver.drop(columns=["cpf_responsavel"])  # remove dado original

# Adicionar metadados de pipeline
df_silver["_ingestao_ts"] = datetime.now().isoformat()
df_silver["_fonte"] = "ERP_CSV_ESTOQUE"
df_silver["_camada"] = "silver"

# Calcular flag de estoque crítico (< 10 unidades)
df_silver["estoque_critico"] = df_silver["quantidade_estoque"] < 10

print(f"  ✅ {len(df_silver)} registros processados para camada Silver.")
print(f"  ✅ CPF mascarado (LGPD) — coluna original removida.")
print(f"  ✅ {df_silver['estoque_critico'].sum()} produto(s) com estoque crítico flagados.")

# ─────────────────────────────────────────────
#  4. OUTPUT
# ─────────────────────────────────────────────
print("\n[OUTPUT] Dados prontos para carga no S3 (simulação local):")
print()
print(df_silver[["sku", "produto", "quantidade_estoque", "estoque_critico",
                  "preco_custo", "fornecedor", "_ingestao_ts"]].to_string(index=False))

# Simula escrita no S3 (salva local como JSON particionado)
output_dir = f"output/estoque/{datetime.now().strftime('%Y/%m/%d')}"
os.makedirs(output_dir, exist_ok=True)
output_path = f"{output_dir}/estoque_silver.json"
df_silver.to_json(output_path, orient="records", indent=2, default_handler=str)

print(f"\n[SUCESSO] Arquivo gerado: {output_path}")

# Relatório de qualidade (simulação Great Expectations)
relatorio = {
    "pipeline": "ingestao_estoque",
    "timestamp": datetime.now().isoformat(),
    "registros_entrada": len(df_raw),
    "registros_saida": len(df_silver),
    "registros_rejeitados": len(df_raw) - len(df_silver),
    "erros": erros,
    "alertas": alertas,
    "status": "SUCESSO_COM_ALERTAS" if alertas else "SUCESSO"
}
with open(f"{output_dir}/relatorio_qualidade.json", "w") as f:
    json.dump(relatorio, f, indent=2, ensure_ascii=False)

print(f"[SUCESSO] Relatório de qualidade gerado.")
print(f"\n{'=' * 60}")
print(f"  STATUS FINAL: {relatorio['status']}")
print(f"  Entrada: {relatorio['registros_entrada']} | Saída: {relatorio['registros_saida']} | Rejeitados: {relatorio['registros_rejeitados']}")
print(f"{'=' * 60}\n")
