from typing import Dict, List, Callable
from datetime import datetime

# conceito de DAG (Directed Acyclic Graph) - base do Airflow

class Task:
    """Representa uma tarefa no DAG"""
    def __init__(self, task_id: str, func: Callable):
        self.task_id = task_id
        self.func = func
        self.dependencies: List[str] = []
    
    def set_upstream(self, *tasks):
        """Define tarefas que devem executar antes desta"""
        for task in tasks:
            if task.task_id not in self.dependencies:
                self.dependencies.append(task.task_id)
        return self

class DAG:
    """Representa um DAG de tarefas"""
    def __init__(self, dag_id: str):
        self.dag_id = dag_id
        self.tasks: Dict[str, Task] = {}
    
    def add_task(self, task: Task):
        """Adiciona uma tarefa ao DAG"""
        self.tasks[task.task_id] = task
    
    def execute(self):
        """Executa as tarefas respeitando as dependências"""
        print(f"Executando DAG: {self.dag_id}")
        executadas = set()
        
        def executar_tarefa(task_id: str):
            if task_id in executadas:
                return
            
            task = self.tasks[task_id]
            # executar dependências primeiro
            for dep in task.dependencies:
                executar_tarefa(dep)
            
            # executar a tarefa
            print(f"  Executando: {task.task_id}")
            task.func()
            executadas.add(task_id)
        
        # executar todas as tarefas
        for task_id in self.tasks:
            executar_tarefa(task_id)
        
        print(f"DAG {self.dag_id} concluído!")

# definindo funções de tarefa
def extrair_dados():
    print("    Extraindo dados...")
    return "dados_extraidos"

def transformar_dados():
    print("    Transformando dados...")
    return "dados_transformados"

def carregar_dados():
    print("    Carregando dados...")
    return "dados_carregados"

def enviar_notificacao():
    print("    Enviando notificação...")
    return "notificacao_enviada"

# criando o DAG
dag = DAG("pipeline_etl")

# criando tarefas
task_extract = Task("extract", extrair_dados)
task_transform = Task("transform", transformar_dados)
task_load = Task("load", carregar_dados)
task_notify = Task("notify", enviar_notificacao)

# definindo dependências
task_transform.set_upstream(task_extract)
task_load.set_upstream(task_transform)
task_notify.set_upstream(task_load)

# adicionando tarefas ao DAG
dag.add_task(task_extract)
dag.add_task(task_transform)
dag.add_task(task_load)
dag.add_task(task_notify)

# executando o DAG
dag.execute()

