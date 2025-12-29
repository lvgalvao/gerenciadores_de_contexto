import json
from pathlib import Path

# trabalhando com arquivos

# criando dados
dados = {
    "nome": "João",
    "idade": 30,
    "cidade": "São Paulo"
}

# escrevendo em arquivo JSON
arquivo_saida = Path("dados.json")
with open(arquivo_saida, "w", encoding="utf-8") as f:
    json.dump(dados, f, indent=2, ensure_ascii=False)

# lendo do arquivo JSON
with open(arquivo_saida, "r", encoding="utf-8") as f:
    dados_lidos = json.load(f)

print("Dados lidos:", dados_lidos)
print("Nome:", dados_lidos["nome"])

