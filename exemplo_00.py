# exemplo_00: Funções básicas em Python

# definindo funções básicas

def soma(x, y):
    """Soma dois números"""
    return x + y

def subtracao(x, y):
    """Subtrai dois números"""
    return x - y

def multiplicacao(x, y):
    """Multiplica dois números"""
    return x * y

def divisao(x, y):
    """Divide dois números"""
    return x / y

# variáveis
valor_01 = 10
valor_02 = 20

# chamando as funções
resultado_soma = soma(valor_01, valor_02)
resultado_subtracao = subtracao(valor_01, valor_02)
resultado_multiplicacao = multiplicacao(valor_01, valor_02)
resultado_divisao = divisao(valor_01, valor_02)

# exibindo os resultados
print(f"Soma: {resultado_soma}")
print(f"Subtração: {resultado_subtracao}")
print(f"Multiplicação: {resultado_multiplicacao}")
print(f"Divisão: {resultado_divisao}")
