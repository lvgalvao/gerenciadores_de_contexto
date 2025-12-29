# exemplo_01: Context Managers e tratamento de erros

from contextlib import suppress

# funções com tratamento de erros

def soma(x, y):
    """Soma dois números"""
    return x + y

def divisao_segura(x, y):
    """Divide dois números com tratamento de erro"""
    with suppress(ZeroDivisionError):
        return x / y
    return None  # retorna None se houver divisão por zero

def divisao_com_mensagem(x, y):
    """Divide dois números retornando mensagem de erro"""
    try:
        resultado = x / y
        return resultado
    except ZeroDivisionError:
        return "Erro: Divisão por zero não permitida"

# variáveis
valor_01 = 10
valor_02 = 0

# testando as funções
print("Testando divisão segura:")
resultado_01 = divisao_segura(valor_01, valor_02)
print(f"Divisão segura (10/0): {resultado_01}")

print("\nTestando divisão com mensagem:")
resultado_02 = divisao_com_mensagem(valor_01, valor_02)
print(f"Divisão com mensagem (10/0): {resultado_02}")

resultado_03 = divisao_com_mensagem(valor_01, 2)
print(f"Divisão com mensagem (10/2): {resultado_03}")

# usando context manager para suprimir exceções
print("\nUsando suppress para ignorar exceções:")
with suppress(ZeroDivisionError):
    resultado = 10 / 0
    print("Esta linha não será executada")
print("Código continua após o suppress")
