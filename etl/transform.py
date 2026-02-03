"""
ETL - TRANSFORMAÇÃO (Transform)
================================
Este script simula um AWS Glue Job processando dados da camada RAW para REFINED.

ANALOGIA AWS:
-------------
- LOCAL: Script Python executado sequencialmente após o Extract
- AWS REAL: AWS Glue Job (PySpark) executado via Glue Workflow ou Step Functions

  Exemplo de arquitetura real:
  S3 Raw Zone
    → AWS Glue Job (PySpark)
      → Transformações com Glue DynamicFrame
        → S3 Refined Zone (Parquet particionado)
          → AWS Glue Data Catalog (Tabela)
            → Amazon Athena (Queries SQL)

OBJETIVO:
---------
1. Ler arquivo JSON mais recente da camada RAW
2. Aplicar transformações com Pandas (na AWS seria PySpark)
3. Selecionar colunas relevantes
4. Adicionar metadados de processamento
5. Converter para formato PARQUET (otimizado para analytics)
6. Salvar na camada REFINED

POR QUE PARQUET?
----------------
✓ Formato colunar (não linha por linha como JSON/CSV)
✓ Compressão eficiente (reduz custos de storage S3 em até 80%)
✓ Query performance: Athena lê apenas colunas necessárias
✓ Schema evolution: Suporta mudanças de schema ao longo do tempo
✓ Compatível com todo ecossistema Big Data (Spark, Athena, Redshift Spectrum)
"""

import pandas as pd
import os
import json
from datetime import datetime
import glob


def get_latest_raw_file():
    """
    Busca o arquivo JSON mais recente na pasta raw

    AWS Equivalent: Glue Job leria do S3 usando path pattern
    s3://bucket/raw/crypto/crypto_*.json
    """
    raw_path = os.path.join('data', 'raw', 'crypto_*.json')
    files = glob.glob(raw_path)

    if not files:
        raise FileNotFoundError("Nenhum arquivo encontrado na camada RAW!")

    # Retorna o arquivo mais recente
    latest_file = max(files, key=os.path.getctime)
    return latest_file


def transform_crypto_data():
    """
    Transforma dados brutos (JSON) em dados refinados (Parquet)

    AWS Equivalent: Glue Job main function
    """
    print("=" * 60)
    print("INICIANDO TRANSFORMAÇÃO DE DADOS (RAW → REFINED)")
    print("=" * 60)

    try:
        # 1. LER DADOS DA CAMADA RAW
        print("\n[STEP 1] Lendo arquivo da camada RAW...")
        raw_file = get_latest_raw_file()
        print(f"[INFO] Arquivo selecionado: {os.path.basename(raw_file)}")

        with open(raw_file, 'r', encoding='utf-8') as f:
            data = json.load(f)

        print(f"[SUCCESS] ✓ Dados carregados: {len(data)} registros")

        # 2. CONVERTER PARA DATAFRAME PANDAS
        # Na AWS, você usaria Spark DataFrame ou Glue DynamicFrame
        print("\n[STEP 2] Convertendo para DataFrame...")
        df = pd.DataFrame(data)
        print(f"[SUCCESS] ✓ DataFrame criado: {df.shape[0]} linhas x {df.shape[1]} colunas")

        # 3. APLICAR TRANSFORMAÇÕES
        print("\n[STEP 3] Aplicando transformações...")

        # 3.1. Converter coluna 'last_updated' para datetime
        print("[INFO] → Convertendo 'last_updated' para datetime")
        df['last_updated'] = pd.to_datetime(df['last_updated'])

        # 3.2. Selecionar apenas colunas úteis (reduz tamanho e melhora performance)
        print("[INFO] → Selecionando colunas relevantes")
        selected_columns = [
            'id',
            'symbol',
            'name',
            'current_price',
            'market_cap',
            'market_cap_rank',
            'total_volume',
            'high_24h',
            'low_24h',
            'price_change_24h',
            'price_change_percentage_24h',
            'circulating_supply',
            'last_updated'
        ]

        df_refined = df[selected_columns].copy()

        # 3.3. Adicionar coluna de metadados (data de processamento)
        # Útil para auditoria e troubleshooting
        print("[INFO] → Adicionando metadados de processamento")
        df_refined['process_date'] = datetime.now().strftime('%Y-%m-%d')
        df_refined['process_timestamp'] = datetime.now()

        # 3.4. Renomear colunas para padrão snake_case (boas práticas)
        print("[INFO] → Padronizando nomes de colunas")
        # (Já estão em snake_case, mas em produção você aplicaria .str.lower().str.replace())

        # 3.5. Remover valores nulos (opcional, dependendo da regra de negócio)
        print(f"[INFO] → Registros antes de limpeza: {len(df_refined)}")
        df_refined = df_refined.dropna(subset=['current_price'])
        print(f"[INFO] → Registros após limpeza: {len(df_refined)}")

        print(f"[SUCCESS] ✓ Transformações aplicadas com sucesso!")

        # 4. SALVAR EM FORMATO PARQUET NA CAMADA REFINED
        print("\n[STEP 4] Salvando na camada REFINED (formato Parquet)...")

        refined_path = os.path.join('data', 'refined')
        os.makedirs(refined_path, exist_ok=True)

        # Nome do arquivo com timestamp
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        parquet_filename = f"crypto_refined_{timestamp}.parquet"
        parquet_filepath = os.path.join(refined_path, parquet_filename)

        # Salvando como Parquet com compressão snappy (padrão AWS Glue)
        df_refined.to_parquet(
            parquet_filepath,
            engine='pyarrow',
            compression='snappy',  # Compressão rápida e eficiente
            index=False
        )

        file_size = os.path.getsize(parquet_filepath)
        print(f"[SUCCESS] ✓ Arquivo Parquet salvo: {parquet_filename}")
        print(f"[INFO] Tamanho: {file_size} bytes ({file_size / 1024:.2f} KB)")

        # Na AWS, você faria:
        # df_spark.write \
        #   .mode("overwrite") \
        #   .partitionBy("process_date") \
        #   .parquet("s3://my-datalake-refined/crypto/")

        # 5. EXIBIR PREVIEW DOS DADOS
        print("\n[PREVIEW] Amostra dos dados processados:")
        print(df_refined.head(3).to_string())

        print("\n" + "=" * 60)
        print("TRANSFORMAÇÃO CONCLUÍDA COM SUCESSO!")
        print("=" * 60)
        print(f"\n[NEXT STEPS] Na AWS, você criaria:")
        print("  1. AWS Glue Crawler para catalogar os dados Parquet")
        print("  2. Tabela no Glue Data Catalog")
        print("  3. Query no Athena para análise SQL")
        print("=" * 60 + "\n")

        return parquet_filepath

    except FileNotFoundError as e:
        print(f"\n[ERROR] ✗ Arquivo não encontrado: {e}")
        raise
    except Exception as e:
        print(f"\n[ERROR] ✗ Erro durante transformação: {e}")
        raise


if __name__ == "__main__":
    # Executando a transformação
    transform_crypto_data()
