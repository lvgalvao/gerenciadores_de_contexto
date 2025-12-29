from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Airflow básico - criando um DAG simples

# argumentos padrão para o DAG
default_args = {
    'owner': 'engenheiro_dados',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# definindo o DAG
dag = DAG(
    'exemplo_etl_basico',
    default_args=default_args,
    description='DAG de exemplo para pipeline ETL básico',
    schedule_interval=timedelta(days=1),  # executa diariamente
    start_date=datetime(2024, 1, 1),
    catchup=False,  # não executa execuções passadas
    tags=['exemplo', 'etl'],
)

# função Python para extrair dados
def extrair_dados():
    print("Extraindo dados da fonte...")
    # simulando extração
    dados = {"total": 100, "status": "sucesso"}
    print(f"Dados extraídos: {dados}")
    return dados

# função Python para transformar dados
def transformar_dados(**context):
    print("Transformando dados...")
    # pegando dados da tarefa anterior via XCom
    dados_extraidos = context['ti'].xcom_pull(task_ids='extract')
    print(f"Transformando: {dados_extraidos}")
    dados_transformados = {"total_processado": dados_extraidos.get("total", 0) * 2}
    print(f"Dados transformados: {dados_transformados}")
    return dados_transformados

# função Python para carregar dados
def carregar_dados(**context):
    print("Carregando dados no destino...")
    dados_transformados = context['ti'].xcom_pull(task_ids='transform')
    print(f"Carregando: {dados_transformados}")
    print("Dados carregados com sucesso!")

# definindo as tarefas
task_extract = PythonOperator(
    task_id='extract',
    python_callable=extrair_dados,
    dag=dag,
)

task_transform = PythonOperator(
    task_id='transform',
    python_callable=transformar_dados,
    dag=dag,
)

task_load = PythonOperator(
    task_id='load',
    python_callable=carregar_dados,
    dag=dag,
)

task_notify = BashOperator(
    task_id='notify',
    bash_command='echo "Pipeline ETL concluído com sucesso!"',
    dag=dag,
)

# definindo a ordem de execução (dependências)
task_extract >> task_transform >> task_load >> task_notify

