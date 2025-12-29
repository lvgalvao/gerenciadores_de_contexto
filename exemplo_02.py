# exemplo_02: Processamento paralelo com ThreadPoolExecutor

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List
import time

# função que simula processamento pesado
def processar_numero(numero: int) -> int:
    """Processa um número (simula operação custosa)"""
    time.sleep(0.1)  # simula processamento
    return numero * numero

# processamento sequencial
print("Processamento sequencial:")
inicio = time.time()
resultados_sequencial: List[int] = []
for i in range(10):
    resultado = processar_numero(i)
    resultados_sequencial.append(resultado)
tempo_sequencial = time.time() - inicio
print(f"Tempo sequencial: {tempo_sequencial:.2f} segundos")
print(f"Resultados: {resultados_sequencial}")

# processamento paralelo com ThreadPoolExecutor
print("\nProcessamento paralelo:")
inicio = time.time()
resultados_paralelo: List[int] = []

with ThreadPoolExecutor(max_workers=5) as executor:
    # submetendo todas as tarefas
    futures = {executor.submit(processar_numero, i): i for i in range(10)}
    
    # coletando resultados conforme completam
    for future in as_completed(futures):
        resultado = future.result()
        resultados_paralelo.append(resultado)

tempo_paralelo = time.time() - inicio
print(f"Tempo paralelo: {tempo_paralelo:.2f} segundos")
print(f"Resultados: {sorted(resultados_paralelo)}")

print(f"\nGanho de performance: {tempo_sequencial/tempo_paralelo:.2f}x mais rápido")
