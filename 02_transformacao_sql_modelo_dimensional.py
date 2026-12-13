"""
ShopFlow - Script de Transformação SQL + Modelo Dimensional
Simula as transformações dbt no Amazon Redshift (camada Silver → Gold).

Autor: Winicius César — estudo de caso acadêmico (ShopFlow é uma empresa fictícia)
Camada: Silver (Staging) → Gold (Data Warehouse - Esquema Estrela)
"""

import sqlite3
import pandas as pd
from datetime import datetime, timedelta
import random

# ─────────────────────────────────────────────
#  SETUP: banco SQLite local simula o Redshift
# ─────────────────────────────────────────────
conn = sqlite3.connect(":memory:")
cur = conn.cursor()

print("=" * 65)
print("  SHOPFLOW — TRANSFORMAÇÃO SQL: MODELO DIMENSIONAL (ESQUEMA ESTRELA)")
print("=" * 65)

# ─────────────────────────────────────────────
#  1. CRIAÇÃO DO STAGING (camada Silver simulada)
# ─────────────────────────────────────────────
print("\n[STAGING] Criando tabelas de origem (Silver)...")

cur.executescript("""
-- Staging: Pedidos vindos do MySQL (OLTP)
CREATE TABLE stg_pedidos (
    pedido_id       INTEGER PRIMARY KEY,
    cliente_id      INTEGER,
    sku             TEXT,
    quantidade      INTEGER,
    preco_unitario  REAL,
    desconto        REAL,
    canal_venda     TEXT,
    data_pedido     TEXT,
    status_pedido   TEXT,
    cidade_cliente  TEXT,
    uf_cliente      TEXT
);

-- Staging: Campanhas de Marketing (API Meta Ads + Google Ads)
CREATE TABLE stg_campanhas (
    campanha_id     INTEGER PRIMARY KEY,
    nome_campanha   TEXT,
    canal           TEXT,
    data            TEXT,
    impressoes      INTEGER,
    cliques         INTEGER,
    conversoes      INTEGER,
    custo_total     REAL
);

-- Staging: Catálogo de Produtos (ERP)
CREATE TABLE stg_produtos (
    sku             TEXT PRIMARY KEY,
    nome_produto    TEXT,
    categoria       TEXT,
    subcategoria    TEXT,
    marca           TEXT,
    preco_custo     REAL
);
""")

# ─────────────────────────────────────────────
#  2. DADOS SIMULADOS
# ─────────────────────────────────────────────
canais = ["Site", "App Mobile", "Marketplace", "WhatsApp"]
status_list = ["Entregue", "Entregue", "Entregue", "Cancelado", "Em trânsito"]
ufs = ["SP", "RJ", "MG", "RS", "PR", "BA"]
cidades = {"SP": "São Paulo", "RJ": "Rio de Janeiro", "MG": "Belo Horizonte",
           "RS": "Porto Alegre", "PR": "Curitiba", "BA": "Salvador"}
skus_info = [
    ("SKU-001", "Notebook Dell i5", "Informática", "Notebooks", "Dell", 2800.00),
    ("SKU-002", "Mouse Logitech MX", "Periféricos", "Mouses", "Logitech", 350.00),
    ("SKU-003", "Teclado Mecânico", "Periféricos", "Teclados", "Keychron", 420.00),
    ("SKU-004", "Monitor 24''", "Informática", "Monitores", "LG", 1100.00),
    ("SKU-005", "Webcam HD 1080p", "Periféricos", "Câmeras", "Logitech", 180.00),
]

# Inserir produtos
cur.executemany("INSERT INTO stg_produtos VALUES (?,?,?,?,?,?)", skus_info)

# Gerar 50 pedidos simulados
pedidos = []
base_date = datetime(2025, 5, 1)
for i in range(1, 51):
    sku_row = random.choice(skus_info)
    uf = random.choice(ufs)
    preco = round(sku_row[5] * random.uniform(1.3, 1.8), 2)
    pedidos.append((
        i, random.randint(1000, 1050), sku_row[0],
        random.randint(1, 3), preco,
        round(random.uniform(0, 0.15), 2),
        random.choice(canais),
        (base_date + timedelta(days=random.randint(0, 44))).strftime("%Y-%m-%d"),
        random.choice(status_list), cidades[uf], uf
    ))
cur.executemany("INSERT INTO stg_pedidos VALUES (?,?,?,?,?,?,?,?,?,?,?)", pedidos)

# Gerar 20 campanhas
campanhas = []
canais_mkt = ["Google Ads", "Meta Ads", "Email", "Push"]
for i in range(1, 21):
    canal = random.choice(canais_mkt)
    impressoes = random.randint(5000, 50000)
    cliques = int(impressoes * random.uniform(0.02, 0.08))
    conversoes = int(cliques * random.uniform(0.03, 0.12))
    campanhas.append((
        i, f"Campanha {canal} #{i}", canal,
        (base_date + timedelta(days=random.randint(0, 44))).strftime("%Y-%m-%d"),
        impressoes, cliques, conversoes,
        round(random.uniform(500, 5000), 2)
    ))
cur.executemany("INSERT INTO stg_campanhas VALUES (?,?,?,?,?,?,?,?)", campanhas)
conn.commit()
print("  ✅ Dados de staging inseridos (50 pedidos, 20 campanhas, 5 produtos).")

# ─────────────────────────────────────────────
#  3. TRANSFORMAÇÕES DBT (SQL no Redshift)
# ─────────────────────────────────────────────
print("\n[TRANSFORMAÇÃO] Construindo modelo dimensional (Esquema Estrela)...")

# --- DIMENSÃO TEMPO ---
cur.executescript("""
CREATE TABLE dim_tempo AS
SELECT DISTINCT
    data_pedido                                   AS data_key,
    CAST(SUBSTR(data_pedido, 1, 4) AS INTEGER)    AS ano,
    CAST(SUBSTR(data_pedido, 6, 2) AS INTEGER)    AS mes,
    CAST(SUBSTR(data_pedido, 9, 2) AS INTEGER)    AS dia,
    CASE CAST(SUBSTR(data_pedido, 6, 2) AS INTEGER)
        WHEN 1 THEN 'Janeiro'   WHEN 2  THEN 'Fevereiro'
        WHEN 3 THEN 'Março'     WHEN 4  THEN 'Abril'
        WHEN 5 THEN 'Maio'      WHEN 6  THEN 'Junho'
        WHEN 7 THEN 'Julho'     WHEN 8  THEN 'Agosto'
        WHEN 9 THEN 'Setembro'  WHEN 10 THEN 'Outubro'
        WHEN 11 THEN 'Novembro' WHEN 12 THEN 'Dezembro'
    END AS nome_mes,
    CASE
        WHEN CAST(SUBSTR(data_pedido, 6, 2) AS INTEGER) IN (12, 1, 2)  THEN 'Q4/Q1'
        WHEN CAST(SUBSTR(data_pedido, 6, 2) AS INTEGER) BETWEEN 3 AND 5 THEN 'Q1/Q2'
        WHEN CAST(SUBSTR(data_pedido, 6, 2) AS INTEGER) BETWEEN 6 AND 8 THEN 'Q2/Q3'
        ELSE 'Q3/Q4'
    END AS trimestre
FROM stg_pedidos;
""")

# --- DIMENSÃO PRODUTO ---
cur.executescript("""
CREATE TABLE dim_produto AS
SELECT
    sku             AS produto_key,
    nome_produto,
    categoria,
    subcategoria,
    marca,
    preco_custo,
    ROUND(preco_custo * 1.55, 2) AS preco_referencia_venda
FROM stg_produtos;
""")

# --- DIMENSÃO CANAL ---
cur.executescript("""
CREATE TABLE dim_canal AS
SELECT DISTINCT
    canal_venda AS canal_key,
    canal_venda AS nome_canal,
    CASE canal_venda
        WHEN 'Site'         THEN 'Digital Próprio'
        WHEN 'App Mobile'   THEN 'Digital Próprio'
        WHEN 'Marketplace'  THEN 'Digital Terceiro'
        WHEN 'WhatsApp'     THEN 'Conversacional'
        ELSE 'Outros'
    END AS tipo_canal
FROM stg_pedidos;
""")

# --- FATO VENDAS ---
cur.executescript("""
CREATE TABLE fato_vendas AS
SELECT
    p.pedido_id,
    p.data_pedido       AS data_key,
    p.sku               AS produto_key,
    p.canal_venda       AS canal_key,
    p.cliente_id,
    p.quantidade,
    ROUND(p.preco_unitario * (1 - p.desconto), 2)           AS receita_liquida,
    ROUND(p.preco_unitario * (1 - p.desconto) * p.quantidade, 2) AS receita_total,
    ROUND((p.preco_unitario * (1 - p.desconto) - pr.preco_custo) * p.quantidade, 2) AS margem_bruta,
    p.desconto,
    p.status_pedido,
    p.cidade_cliente,
    p.uf_cliente
FROM stg_pedidos p
JOIN dim_produto pr ON p.sku = pr.produto_key
WHERE p.status_pedido != 'Cancelado';
""")

# --- FATO MARKETING ---
cur.executescript("""
CREATE TABLE fato_marketing AS
SELECT
    c.campanha_id,
    c.data          AS data_key,
    c.canal,
    c.nome_campanha,
    c.impressoes,
    c.cliques,
    c.conversoes,
    c.custo_total,
    ROUND(CAST(c.cliques AS REAL) / NULLIF(c.impressoes, 0) * 100, 2)     AS ctr,
    ROUND(CAST(c.conversoes AS REAL) / NULLIF(c.cliques, 0) * 100, 2)     AS taxa_conversao,
    ROUND(c.custo_total / NULLIF(c.conversoes, 0), 2)                     AS cac
FROM stg_campanhas c;
""")

conn.commit()
print("  ✅ dim_tempo criada.")
print("  ✅ dim_produto criada.")
print("  ✅ dim_canal criada.")
print("  ✅ fato_vendas criada (pedidos cancelados excluídos).")
print("  ✅ fato_marketing criada (CTR, taxa conversão e CAC calculados).")

# ─────────────────────────────────────────────
#  4. ANÁLISES GERENCIAIS (simulação do QuickSight)
# ─────────────────────────────────────────────
print("\n[ANÁLISE] Executando queries analíticas no modelo Gold...\n")

# Receita por canal
print("━━ RECEITA TOTAL POR CANAL DE VENDA ━━")
df_canal = pd.read_sql("""
    SELECT fv.canal_key, dc.tipo_canal,
           COUNT(*) AS qtd_pedidos,
           ROUND(SUM(fv.receita_total), 2) AS receita_total,
           ROUND(AVG(fv.receita_total), 2) AS ticket_medio
    FROM fato_vendas fv
    JOIN dim_canal dc ON fv.canal_key = dc.canal_key
    GROUP BY fv.canal_key, dc.tipo_canal
    ORDER BY receita_total DESC
""", conn)
print(df_canal.to_string(index=False))

# Margem por categoria
print("\n━━ MARGEM BRUTA POR CATEGORIA DE PRODUTO ━━")
df_margem = pd.read_sql("""
    SELECT dp.categoria,
           COUNT(*) AS qtd_vendas,
           ROUND(SUM(fv.receita_total), 2) AS receita,
           ROUND(SUM(fv.margem_bruta), 2)  AS margem_bruta,
           ROUND(SUM(fv.margem_bruta) / NULLIF(SUM(fv.receita_total), 0) * 100, 1) AS margem_pct
    FROM fato_vendas fv
    JOIN dim_produto dp ON fv.produto_key = dp.produto_key
    GROUP BY dp.categoria
    ORDER BY margem_bruta DESC
""", conn)
print(df_margem.to_string(index=False))

# Top campanhas por CAC
print("\n━━ TOP 5 CAMPANHAS — MENOR CAC (Custo por Aquisição) ━━")
df_mkt = pd.read_sql("""
    SELECT nome_campanha, canal, conversoes,
           ROUND(custo_total, 2) AS investimento,
           ROUND(cac, 2)         AS cac,
           ROUND(ctr, 2)         AS ctr_pct
    FROM fato_marketing
    WHERE conversoes > 0
    ORDER BY cac ASC
    LIMIT 5
""", conn)
print(df_mkt.to_string(index=False))

print("\n[SUCESSO] Modelo dimensional construído e análises concluídas!")
print(f"\n{'=' * 65}")
print(f"  Tabelas Gold disponíveis: fato_vendas, fato_marketing,")
print(f"  dim_produto, dim_tempo, dim_canal")
print(f"  Prontas para consumo por Amazon QuickSight / Power BI")
print(f"{'=' * 65}\n")

conn.close()
