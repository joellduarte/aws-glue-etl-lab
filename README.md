# 🚀 AWS Glue Local Lab - Pipeline ETL de Criptomoedas

![Python Version](https://img.shields.io/badge/python-3.8%2B-blue)
![AWS](https://img.shields.io/badge/AWS-Glue%20%7C%20Lambda%20%7C%20S3-orange)
![License](https://img.shields.io/badge/license-MIT-green)

> **Projeto prático para simular localmente um pipeline ETL que rodaria no AWS Glue**

Este projeto demonstra como construir um pipeline de dados completo que extrai informações de criptomoedas, processa e armazena em formato otimizado, simulando a arquitetura de um **Data Lake na AWS**.

---

## 📋 Índice

- [Visão Geral](#-visão-geral)
- [Arquitetura](#-arquitetura)
- [Estrutura do Projeto](#-estrutura-do-projeto)
- [Pré-requisitos](#-pré-requisitos)
- [Instalação](#-instalação)
- [Como Executar](#-como-executar)
- [Comparativo: Local vs AWS](#-comparativo-local-vs-aws)
- [Por Que Parquet?](#-por-que-parquet)
- [Tecnologias Utilizadas](#-tecnologias-utilizadas)
- [Próximos Passos](#-próximos-passos)

---

## 🎯 Visão Geral

Este pipeline realiza as seguintes operações:

1. **EXTRACT** - Consulta a API pública da CoinGecko para obter dados de Bitcoin, Ethereum e Solana
2. **TRANSFORM** - Processa os dados brutos com Pandas e converte para formato Parquet
3. **LOAD** - Salva os dados refinados em estrutura de Data Lake simulada

### Fluxo de Dados

```
API CoinGecko
     ↓
[EXTRACT] → data/raw/ (JSON)
     ↓
[TRANSFORM] → Pandas Processing
     ↓
[LOAD] → data/refined/ (Parquet)
```

---

## 🏗️ Arquitetura

### Arquitetura Local (Este Projeto)

```
┌─────────────────────────────────────────────────────────────┐
│                     PIPELINE LOCAL                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. main.py (Orquestrador)                                 │
│      │                                                      │
│      ├──► etl/extract.py                                   │
│      │      └─► API CoinGecko → data/raw/*.json           │
│      │                                                      │
│      └──► etl/transform.py                                 │
│             └─► data/raw/*.json → data/refined/*.parquet  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Arquitetura AWS Real (Equivalente)

```
┌────────────────────────────────────────────────────────────────────┐
│                        AWS DATA LAKE PIPELINE                      │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  EventBridge (Scheduler)                                          │
│      │                                                             │
│      ├──► Lambda Function (Extract)                               │
│      │      └─► API CoinGecko → S3://bucket/raw/crypto/*.json    │
│      │                                                             │
│      └──► AWS Glue Job (Transform - PySpark)                      │
│             └─► S3 Raw → S3://bucket/refined/crypto/*.parquet    │
│                     │                                             │
│                     └──► Glue Crawler                             │
│                             └─► Glue Data Catalog                 │
│                                     │                             │
│                                     ├──► Amazon Athena (SQL)      │
│                                     ├──► Amazon Redshift          │
│                                     └──► Amazon QuickSight        │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Estrutura do Projeto

```
aws_glue_local_lab/
│
├── data/                          # Simula buckets S3
│   ├── raw/                       # Raw Zone (dados brutos)
│   │   └── crypto_*.json          # Dados JSON da API
│   │
│   └── refined/                   # Refined Zone (dados processados)
│       └── crypto_refined_*.parquet  # Dados otimizados
│
├── etl/                           # Scripts ETL
│   ├── extract.py                 # Extração de dados (simula Lambda)
│   └── transform.py               # Transformação (simula Glue Job)
│
├── main.py                        # Orquestrador (simula Step Functions)
├── requirements.txt               # Dependências Python
└── README.md                      # Este arquivo
```

---

## 🔧 Pré-requisitos

- **Python 3.8+** instalado
- **pip** (gerenciador de pacotes Python)
- Conexão com a internet (para consultar API CoinGecko)

---

## 📦 Instalação

### 1. Clone ou baixe este projeto

```bash
cd aws_glue_local_lab
```

### 2. Crie um ambiente virtual (recomendado)

**Linux/Mac:**
```bash
python3 -m venv venv
source venv/bin/activate
```

**Windows (PowerShell):**
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

**Windows (CMD):**
```cmd
python -m venv venv
venv\Scripts\activate.bat
```

### 3. Instale as dependências

```bash
pip install -r requirements.txt
```

---

## ▶️ Como Executar

### Executar o Pipeline Completo

```bash
python main.py
```

### Executar Etapas Individualmente

**Apenas Extract:**
```bash
python etl/extract.py
```

**Apenas Transform:**
```bash
python etl/transform.py
```

### Visualizar Dados Processados

```bash
python -c "import pandas as pd; df = pd.read_parquet('data/refined/crypto_refined_*.parquet'); print(df)"
```

## 📸 Logs de Execução

Aqui está o pipeline rodando localmente, demonstrando a extração da API e a transformação para Parquet.

### 1. Início da Execução (Extract)
![Log de Início](execution_start.png)

### 2. Finalização e Validação dos Dados (Transform & Load)
Observe a conversão de tipos (datas) e o formato final dos dados.
![Log de Resultado](execution_result.png)

---

## 🔄 Comparativo: Local vs AWS

| Componente | Local (Este Projeto) | AWS Real | Justificativa AWS |
|------------|---------------------|----------|-------------------|
| **Orquestração** | `main.py` (script sequencial) | AWS Step Functions ou Glue Workflow | Orquestração visual, retry automático, notificações |
| **Extração** | `extract.py` (requests) | AWS Lambda + EventBridge | Serverless, escala automática, baixo custo |
| **Storage Raw** | `data/raw/*.json` | S3 Raw Zone | Durabilidade 99.999999999%, versionamento, lifecycle |
| **Transformação** | `transform.py` (Pandas) | AWS Glue Job (PySpark) | Processamento distribuído, escala para TB/PB |
| **Storage Refined** | `data/refined/*.parquet` | S3 Refined Zone (particionado) | Armazenamento colunar, queries otimizadas |
| **Catálogo** | Não existe | AWS Glue Data Catalog | Schema registry, versionamento, metadados |
| **Query Engine** | Pandas local | Amazon Athena | SQL serverless, paga por TB escaneado |
| **Monitoramento** | Print statements | CloudWatch Logs + Metrics | Dashboards, alarmes, troubleshooting |
| **Custo** | Gratuito (local) | Pay-as-you-go | Lambda: $0.20/1M requests, S3: $0.023/GB, Glue: $0.44/DPU-hora |

---

## 📊 Por Que Parquet?

### O Problema com JSON/CSV

```
Arquivo JSON:
- Formato linha por linha (row-based)
- Sem compressão eficiente
- Query lê o arquivo inteiro
- Tamanho: 1.5 MB para 1000 registros
```

### A Solução: Parquet

```
Arquivo Parquet:
- Formato colunar (column-based)
- Compressão Snappy integrada
- Query lê apenas colunas necessárias
- Tamanho: 300 KB para 1000 registros (80% menor!)
```

### Comparação Prática

| Métrica | JSON | Parquet | Economia |
|---------|------|---------|----------|
| **Tamanho do arquivo** | 1.5 MB | 0.3 MB | **80%** |
| **Tempo de leitura (Athena)** | 5s | 1s | **80%** |
| **Custo de query (Athena)** | $5/TB | $1/TB | **80%** |
| **Colunas lidas** | Todas | Apenas necessárias | Otimizado |

### Quando Usar Parquet?

✅ **USE Parquet quando:**
- Dados serão consultados com SQL (Athena, Redshift Spectrum)
- Precisa de performance em queries analíticas
- Storage cost é uma preocupação
- Trabalha com grandes volumes (> 100 GB)

❌ **NÃO USE Parquet quando:**
- Dados mudam constantemente (updates frequentes)
- Precisa de acesso aleatório linha por linha
- Arquivos muito pequenos (< 10 MB)
- Streaming em tempo real (use Avro/JSON)

---

## 🛠️ Tecnologias Utilizadas

| Tecnologia | Versão | Uso |
|------------|--------|-----|
| **Python** | 3.8+ | Linguagem principal |
| **Pandas** | 2.1.4 | Processamento de dados (DataFrame) |
| **Requests** | 2.31.0 | HTTP client para APIs |
| **PyArrow** | 14.0.2 | Engine para ler/escrever Parquet |
| **FastParquet** | 2023.10.1 | Engine alternativo para Parquet |

---

## 🚀 Próximos Passos

### Para Expandir Este Projeto

1. **Adicionar mais fontes de dados**
   - Integrar com outras APIs (Alpha Vantage, Yahoo Finance)
   - Múltiplas criptomoedas

2. **Implementar particionamento**
   ```python
   # Particionar por data
   df.to_parquet('data/refined/', partition_cols=['process_date'])
   ```

3. **Adicionar Data Quality checks**
   - Validação de schema (Great Expectations)
   - Testes de integridade

4. **Criar queries analíticas**
   - DuckDB para queries SQL locais
   - Análises de tendências

### Para Migrar para AWS

1. **Setup da infraestrutura**
   ```bash
   # Criar buckets S3
   aws s3 mb s3://my-datalake-raw
   aws s3 mb s3://my-datalake-refined
   ```

2. **Deploy do Lambda (Extract)**
   ```bash
   # Empacotar e fazer upload
   zip -r lambda.zip extract.py
   aws lambda create-function --function-name crypto-extract
   ```

3. **Criar Glue Job (Transform)**
   ```bash
   # Upload do script para S3
   aws s3 cp transform.py s3://my-glue-scripts/

   # Criar job
   aws glue create-job --name crypto-transform \
     --role AWSGlueServiceRole \
     --command '{"Name":"glueetl","ScriptLocation":"s3://my-glue-scripts/transform.py"}'
   ```

4. **Orquestrar com Step Functions**
   - Criar State Machine
   - Definir fluxo: Lambda → Glue Job → Crawler

5. **Configurar Glue Crawler**
   ```bash
   aws glue create-crawler --name crypto-crawler \
     --role AWSGlueServiceRole \
     --database-name crypto_db \
     --targets '{"S3Targets":[{"Path":"s3://my-datalake-refined/"}]}'
   ```

6. **Queries no Athena**
   ```sql
   SELECT symbol, AVG(current_price) as avg_price
   FROM crypto_db.crypto_refined
   GROUP BY symbol
   ORDER BY avg_price DESC;
   ```

---

## ⚡ Metodologia de Desenvolvimento

Este projeto adota uma abordagem moderna de engenharia de software, onde o foco humano está na **Arquitetura e Estratégia**, enquanto a IA atua na aceleração da codificação.

* **Planejamento & Arquitetura (Humano):**
    * Definição da arquitetura de Data Lake (Camadas Raw vs. Refined).
    * Escolha da stack tecnológica (Python, Pandas, Parquet) visando otimização de custos e performance.
    * Definição da lógica de transformação e modelagem de dados.
* **Execução & Codificação (IA - Claude 3.5 Sonnet):**
    * Geração de boilerplate e sintaxe de código baseada nos requisitos arquiteturais definidos.
    * **Ganho de Produtividade:** O uso estratégico de IA permitiu reduzir o tempo de desenvolvimento de ~5 horas para ~1.5 horas, mantendo o foco na qualidade da solução.

---

## 📝 Licença

Este projeto é livre para uso educacional e comercial.

---

## 👨‍💻 Autor

Projeto desenvolvido como laboratório prático para aprendizado de AWS Glue e Data Engineering.

---

## 📚 Referências

- [AWS Glue Documentation](https://docs.aws.amazon.com/glue/)
- [Apache Parquet Format](https://parquet.apache.org/docs/)
- [CoinGecko API](https://www.coingecko.com/en/api)
- [AWS Well-Architected Framework](https://aws.amazon.com/architecture/well-architected/)

---
