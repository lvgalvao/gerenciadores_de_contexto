import schedule
import time
from datetime import datetime
from pathlib import Path

# agendamento de tarefas

def tarefa_processar_dados():
    """Tarefa que será executada em intervalos"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] Processando dados...")
    
    # simulando processamento
    arquivo_log = Path("log_processamento.txt")
    with open(arquivo_log, "a", encoding="utf-8") as f:
        f.write(f"{timestamp} - Dados processados com sucesso\n")
    
    print(f"[{timestamp}] Tarefa concluída!")

def tarefa_limpar_arquivos_antigos():
    """Tarefa para limpeza periódica"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] Limpando arquivos antigos...")
    # lógica de limpeza aqui
    print(f"[{timestamp}] Limpeza concluída!")

# agendando tarefas
schedule.every(5).seconds.do(tarefa_processar_dados)  # a cada 5 segundos
schedule.every(30).seconds.do(tarefa_limpar_arquivos_antigos)  # a cada 30 segundos

print("Agendador iniciado. Pressione Ctrl+C para parar.")
print("Tarefas agendadas:")
print("  - Processar dados: a cada 5 segundos")
print("  - Limpar arquivos: a cada 30 segundos")
print()

# executando o loop de agendamento (executar por tempo limitado para exemplo)
tempo_inicio = time.time()
tempo_limite = 60  # 60 segundos

while time.time() - tempo_inicio < tempo_limite:
    schedule.run_pending()
    time.sleep(1)

print("\nAgendador finalizado.")

