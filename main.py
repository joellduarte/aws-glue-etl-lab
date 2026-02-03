"""
ORQUESTRADOR DO PIPELINE ETL
=============================
Este script simula um orquestrador de pipeline de dados (AWS Step Functions ou Glue Workflow)

ANALOGIA AWS:
-------------
- LOCAL: Script Python que chama Extract → Transform sequencialmente
- AWS REAL: AWS Step Functions ou AWS Glue Workflow

  Exemplo de arquitetura real:

  Step Functions State Machine:
    1. Lambda Extract (API → S3 Raw)
       ↓
    2. Glue Job Transform (S3 Raw → S3 Refined)
       ↓
    3. Glue Crawler (Catalogar no Data Catalog)
       ↓
    4. SNS Notification (Sucesso/Falha)

  Ou Glue Workflow:
    1. Trigger (Schedule/On-Demand)
       ↓
    2. Glue Crawler Source
       ↓
    3. Glue Job Transform
       ↓
    4. Glue Crawler Target

FLUXO DESTE PIPELINE:
---------------------
1. EXTRACT: Consulta API CoinGecko → Salva JSON em data/raw/
2. TRANSFORM: Lê JSON → Processa com Pandas → Salva Parquet em data/refined/
"""

import sys
import os
from datetime import datetime

# Adiciona o diretório etl ao path para imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'etl'))

from extract import extract_crypto_data
from transform import transform_crypto_data


def print_header(message):
    """Imprime cabeçalho formatado"""
    print("\n" + "=" * 70)
    print(f"  {message}")
    print("=" * 70)


def main():
    """
    Função principal que orquestra todo o pipeline ETL

    AWS Equivalent: Step Functions Workflow Definition
    """
    pipeline_start = datetime.now()

    print_header("🚀 INICIANDO PIPELINE ETL - CRYPTO DATA LAKE")
    print(f"Timestamp: {pipeline_start.strftime('%Y-%m-%d %H:%M:%S')}")
    print("\nArquitetura Simulada:")
    print("  📥 EXTRACT  → API CoinGecko → data/raw/ (JSON)")
    print("  ⚙️  TRANSFORM → data/raw/ → data/refined/ (Parquet)")

    try:
        # =================================================================
        # ETAPA 1: EXTRACT (Ingestão de dados)
        # =================================================================
        print_header("ETAPA 1/2: EXTRACT - Ingestão de Dados")
        print("AWS Equivalent: Lambda Function triggered by EventBridge\n")

        extract_start = datetime.now()
        raw_file = extract_crypto_data()
        extract_duration = (datetime.now() - extract_start).total_seconds()

        print(f"✓ Extract concluído em {extract_duration:.2f} segundos")
        print(f"✓ Arquivo gerado: {raw_file}")

        # =================================================================
        # ETAPA 2: TRANSFORM (Processamento e conversão)
        # =================================================================
        print_header("ETAPA 2/2: TRANSFORM - Processamento de Dados")
        print("AWS Equivalent: AWS Glue Job (PySpark)\n")

        transform_start = datetime.now()
        refined_file = transform_crypto_data()
        transform_duration = (datetime.now() - transform_start).total_seconds()

        print(f"✓ Transform concluído em {transform_duration:.2f} segundos")
        print(f"✓ Arquivo gerado: {refined_file}")

        # =================================================================
        # PIPELINE CONCLUÍDO COM SUCESSO
        # =================================================================
        pipeline_duration = (datetime.now() - pipeline_start).total_seconds()

        print_header("✅ PIPELINE CONCLUÍDO COM SUCESSO!")
        print(f"\n📊 RESUMO DA EXECUÇÃO:")
        print(f"  • Tempo total: {pipeline_duration:.2f} segundos")
        print(f"  • Extract: {extract_duration:.2f}s")
        print(f"  • Transform: {transform_duration:.2f}s")
        print(f"\n📁 ARQUIVOS GERADOS:")
        print(f"  • RAW: {raw_file}")
        print(f"  • REFINED: {refined_file}")

        print("\n🎯 PRÓXIMOS PASSOS (se estivesse na AWS):")
        print("  1. Executar Glue Crawler para catalogar dados Parquet")
        print("  2. Criar tabela no Glue Data Catalog")
        print("  3. Consultar dados via Amazon Athena (SQL)")
        print("  4. Criar dashboard no QuickSight ou conectar ao Redshift")

        print("\n" + "=" * 70)
        print("  💡 Para validar os dados localmente:")
        print("     python -c \"import pandas as pd; print(pd.read_parquet('{}'))\"".format(refined_file))
        print("=" * 70 + "\n")

        return 0  # Exit code success

    except Exception as e:
        # =================================================================
        # TRATAMENTO DE ERROS
        # =================================================================
        print_header("❌ ERRO NO PIPELINE")
        print(f"\n[ERROR] {str(e)}")
        print("\nNa AWS, este erro seria:")
        print("  • Capturado pelo Step Functions")
        print("  • Notificado via SNS/CloudWatch Alarms")
        print("  • Registrado no CloudWatch Logs")

        return 1  # Exit code error


if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)
