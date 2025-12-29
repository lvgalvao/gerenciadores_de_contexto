import requests
import json
from pathlib import Path
from typing import List, Dict, Any

# ETL básico: Extract, Transform, Load

def extract(url: str) -> List[Dict[str, Any]]:
    """Extrai dados de uma API"""
    print("Extraindo dados...")
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json()

def transform(dados: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Transforma os dados"""
    print("Transformando dados...")
    dados_transformados = []
    for item in dados:
        dados_transformados.append({
            "id": item.get("id"),
            "nome": item.get("name", "").upper(),
            "email": item.get("email", "").lower(),
            "cidade": item.get("address", {}).get("city", "N/A")
        })
    return dados_transformados

def load(dados: List[Dict[str, Any]], arquivo_saida: str):
    """Carrega os dados em um arquivo"""
    print("Carregando dados...")
    arquivo = Path(arquivo_saida)
    with open(arquivo, "w", encoding="utf-8") as f:
        json.dump(dados, f, indent=2, ensure_ascii=False)
    print(f"Dados salvos em {arquivo_saida}")

# executando o pipeline ETL
try:
    url_api = "https://jsonplaceholder.typicode.com/users"
    
    # Extract
    dados_brutos = extract(url_api)
    
    # Transform
    dados_processados = transform(dados_brutos)
    
    # Load
    load(dados_processados, "usuarios_processados.json")
    
    print(f"\nPipeline ETL concluído! {len(dados_processados)} registros processados.")
    
except Exception as e:
    print(f"Erro no pipeline ETL: {e}")

