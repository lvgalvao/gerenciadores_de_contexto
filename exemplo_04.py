import requests
from typing import Dict, Any

# trabalhando com APIs HTTP

def buscar_dados_api(url: str) -> Dict[str, Any]:
    """Faz uma requisição GET para uma API"""
    response = requests.get(url, timeout=10)
    response.raise_for_status()  # levanta exceção se status não for 2xx
    return response.json()

# exemplo de uso
try:
    # API pública de exemplo (JSONPlaceholder)
    url = "https://jsonplaceholder.typicode.com/users/1"
    dados_usuario = buscar_dados_api(url)
    
    print("Dados do usuário:")
    print(f"Nome: {dados_usuario.get('name')}")
    print(f"Email: {dados_usuario.get('email')}")
    print(f"Cidade: {dados_usuario.get('address', {}).get('city')}")
    
except requests.exceptions.RequestException as e:
    print(f"Erro ao buscar dados: {e}")

