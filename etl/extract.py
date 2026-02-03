"""
ETL - EXTRAÇÃO (Extract)
=============================
Este script simula a camada de INGESTÃO de dados de uma arquitetura de Data Lake na AWS.

ANALOGIA AWS:
-------------
- LOCAL: Script Python executado manualmente ou via cron
- AWS REAL: AWS Lambda function com trigger do EventBridge (CloudWatch Events)

  Exemplo de arquitetura real:
  EventBridge Rule (cron: 0 8 * * ? *)
    → Lambda Function
      → API CoinGecko
        → S3 Bucket (raw-zone/crypto/)

OBJETIVO:
---------
1. Consultar API pública da CoinGecko
2. Extrair dados de criptomoedas (Bitcoin, Ethereum, Solana)
3. Salvar dados brutos em formato JSON na camada RAW (S3 Raw Zone)
4. Incluir timestamp no nome do arquivo para versionamento
"""

import requests
import json
import os
from datetime import datetime


def extract_crypto_data():
    """
    Extrai dados de criptomoedas da API CoinGecko

    AWS Equivalent: Lambda Handler Function
    """
    print("=" * 60)
    print("INICIANDO EXTRAÇÃO DE DADOS DA API COINGECKO")
    print("=" * 60)

    # URL da API CoinGecko (API pública - sem necessidade de API Key)
    api_url = "https://api.coingecko.com/api/v3/coins/markets"

    # Parâmetros da requisição
    params = {
        'vs_currency': 'usd',
        'ids': 'bitcoin,ethereum,solana',
        'order': 'market_cap_desc',
        'per_page': 10,
        'page': 1,
        'sparkline': False
    }

    try:
        # Fazendo a requisição à API
        print(f"\n[INFO] Consultando API: {api_url}")
        print(f"[INFO] Parâmetros: {params}")

        response = requests.get(api_url, params=params, timeout=30)
        response.raise_for_status()  # Levanta exceção se status code != 200

        # Convertendo resposta para JSON
        data = response.json()

        print(f"[SUCCESS] ✓ Dados extraídos com sucesso!")
        print(f"[INFO] Total de registros: {len(data)}")

        # Gerando timestamp para o nome do arquivo
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

        # Definindo caminho de salvamento (simula S3 bucket path)
        # AWS Real: s3://my-datalake/raw/crypto/crypto_2023-10-27_10-30-00.json
        raw_data_path = os.path.join('data', 'raw')
        os.makedirs(raw_data_path, exist_ok=True)

        filename = f"crypto_{timestamp}.json"
        filepath = os.path.join(raw_data_path, filename)

        # Salvando dados brutos em JSON
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

        print(f"\n[SUCCESS] ✓ Arquivo salvo em: {filepath}")
        print(f"[INFO] Tamanho do arquivo: {os.path.getsize(filepath)} bytes")

        # Na AWS, você faria:
        # s3_client.put_object(
        #     Bucket='my-datalake-raw',
        #     Key=f'crypto/{filename}',
        #     Body=json.dumps(data)
        # )

        print("\n" + "=" * 60)
        print("EXTRAÇÃO CONCLUÍDA COM SUCESSO!")
        print("=" * 60 + "\n")

        return filepath

    except requests.exceptions.RequestException as e:
        print(f"\n[ERROR] ✗ Erro ao consultar API: {e}")
        raise
    except Exception as e:
        print(f"\n[ERROR] ✗ Erro inesperado: {e}")
        raise


if __name__ == "__main__":
    # Executando a extração
    extract_crypto_data()
