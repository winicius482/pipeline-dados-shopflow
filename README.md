# 🛒 ShopFlow: Pipeline de Engenharia de Dados

Estudo de caso acadêmico de um pipeline de dados para o **ShopFlow**, um e-commerce fictício. O projeto cobre o caminho completo do dado: da ingestão dos arquivos brutos até um modelo dimensional pronto para BI, com qualidade de dados, LGPD e monitoramento.

> Os scripts rodam localmente e simulam os serviços de nuvem da arquitetura proposta: **SQLite** no lugar do Amazon Redshift, **JSON local** no lugar do S3 e checagens em **Python** no lugar do Great Expectations.

## 🏗️ Arquitetura

```
Fontes (ERP/CSV, MySQL, APIs de anúncios)
        │
        ▼
Bronze  → dados brutos
        │  validação de qualidade + limpeza + LGPD
        ▼
Silver  → dados limpos e padronizados
        │  modelagem dimensional em SQL
        ▼
Gold    → esquema estrela (fatos e dimensões)
        │
        ▼
BI (Power BI / QuickSight) + monitoramento DataOps
```

## 📂 Scripts

| Script | Etapa | O que faz |
|---|---|---|
| `01_ingestao_csv_estoque.py` | Bronze → Silver | Ingestão do estoque com 4 checagens de qualidade (SKU nulo, estoque negativo, ruptura e dado desatualizado), limpeza, mascaramento de CPF com SHA-256 (LGPD), metadados de linhagem e relatório de qualidade em JSON |
| `02_transformacao_sql_modelo_dimensional.py` | Silver → Gold | Esquema estrela em SQL com `dim_tempo`, `dim_produto`, `dim_canal`, `fato_vendas` e `fato_marketing` (CTR, taxa de conversão e CAC), mais consultas de receita por canal, margem por categoria e campanhas com menor CAC |
| `03_monitoramento_dataops.py` | DataOps | Relatório de saúde do pipeline: status das DAGs, testes de qualidade, alertas por criticidade e acompanhamento de SLA |

## 🛠️ Tecnologias

Python · Pandas · SQL · SQLite · Modelagem dimensional · Qualidade de dados · LGPD · DataOps

## ▶️ Como rodar

```bash
git clone https://github.com/winicius482/pipeline-dados-shopflow.git
cd pipeline-dados-shopflow
pip install pandas
python 01_ingestao_csv_estoque.py
python 02_transformacao_sql_modelo_dimensional.py
python 03_monitoramento_dataops.py
```

O script 01 grava a camada Silver e o relatório de qualidade em `output/estoque/AAAA/MM/DD/`.

## 💡 Próximos passos

- Orquestrar as etapas com Apache Airflow
- Ler dados de arquivos e bancos reais no lugar dos dados simulados
- Publicar um dashboard em Power BI sobre a camada Gold

## 👤 Autor

**Winicius César** · [LinkedIn](https://www.linkedin.com/in/winicius-cesar) · [Portfólio](https://portfoliowinicius.vercel.app)
