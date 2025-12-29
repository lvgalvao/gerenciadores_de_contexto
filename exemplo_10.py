from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import requests
import json
from pathlib import Path

# DAG completo do Airflow com ETL de dados reais

default_args = {
    'owner': 'engenheiro_dados',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'pipeline_etl_completo',
    default_args=default_args,
    description='Pipeline ETL completo extraindo de API, transformando e carregando em banco',
    schedule_interval='@daily',  # executa diariamente à meia-noite
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'api', 'postgres', 'producao'],
)

# Tarefa 1: Extrair dados de API externa
def extrair_dados_api(**context):
    """Extrai dados de uma API externa"""
    print("Iniciando extração de dados da API...")
    
    try:
        url = "https://jsonplaceholder.typicode.com/users"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        dados = response.json()
        
        # salvando dados brutos para backup
        arquivo_backup = Path(f"/tmp/dados_brutos_{context['ds']}.json")
        with open(arquivo_backup, 'w', encoding='utf-8') as f:
            json.dump(dados, f, indent=2, ensure_ascii=False)
        
        print(f"Extraídos {len(dados)} registros da API")
        return dados
        
    except Exception as e:
        print(f"Erro na extração: {e}")
        raise

# Tarefa 2: Transformar dados
def transformar_dados(**context):
    """Transforma os dados extraídos"""
    print("Iniciando transformação de dados...")
    
    dados_extraidos = context['ti'].xcom_pull(task_ids='extrair_dados')
    
    dados_transformados = []
    for item in dados_extraidos:
        dados_transformados.append({
            'id': item.get('id'),
            'nome': item.get('name', '').upper(),
            'email': item.get('email', '').lower(),
            'cidade': item.get('address', {}).get('city', 'N/A'),
            'empresa': item.get('company', {}).get('name', 'N/A'),
            'data_processamento': context['ds']
        })
    
    print(f"Transformados {len(dados_transformados)} registros")
    return dados_transformados

# Tarefa 3: Carregar dados no banco
def carregar_dados_banco(**context):
    """Carrega dados transformados no banco de dados"""
    print("Iniciando carregamento no banco de dados...")
    
    dados_transformados = context['ti'].xcom_pull(task_ids='transformar_dados')
    
    # usando PostgresHook para conexão
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # criando tabela se não existir
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS usuarios_processados (
        id INTEGER PRIMARY KEY,
        nome VARCHAR(255),
        email VARCHAR(255),
        cidade VARCHAR(255),
        empresa VARCHAR(255),
        data_processamento DATE,
        data_criacao TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    postgres_hook.run(create_table_sql)
    
    # inserindo dados
    for registro in dados_transformados:
        insert_sql = """
        INSERT INTO usuarios_processados 
        (id, nome, email, cidade, empresa, data_processamento)
        VALUES (%(id)s, %(nome)s, %(email)s, %(cidade)s, %(empresa)s, %(data_processamento)s)
        ON CONFLICT (id) DO UPDATE SET
            nome = EXCLUDED.nome,
            email = EXCLUDED.email,
            cidade = EXCLUDED.cidade,
            empresa = EXCLUDED.empresa,
            data_processamento = EXCLUDED.data_processamento;
        """
        postgres_hook.run(insert_sql, parameters=registro)
    
    print(f"Carregados {len(dados_transformados)} registros no banco")

# Tarefa 4: Validar dados carregados
def validar_dados(**context):
    """Valida se os dados foram carregados corretamente"""
    print("Validando dados carregados...")
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # contando registros
    count_sql = "SELECT COUNT(*) FROM usuarios_processados WHERE data_processamento = %(data)s"
    resultado = postgres_hook.get_first(
        count_sql, 
        parameters={'data': context['ds']}
    )
    
    total_registros = resultado[0] if resultado else 0
    print(f"Total de registros carregados: {total_registros}")
    
    if total_registros == 0:
        raise ValueError("Nenhum registro foi carregado!")
    
    return total_registros

# Definindo as tarefas
task_extrair = PythonOperator(
    task_id='extrair_dados',
    python_callable=extrair_dados_api,
    dag=dag,
)

task_transformar = PythonOperator(
    task_id='transformar_dados',
    python_callable=transformar_dados,
    dag=dag,
)

task_carregar = PythonOperator(
    task_id='carregar_dados',
    python_callable=carregar_dados_banco,
    dag=dag,
)

task_validar = PythonOperator(
    task_id='validar_dados',
    python_callable=validar_dados,
    dag=dag,
)

task_notificar = BashOperator(
    task_id='notificar_sucesso',
    bash_command='echo "Pipeline ETL executado com sucesso em {{ ds }}"',
    dag=dag,
)

# Definindo a ordem de execução
task_extrair >> task_transformar >> task_carregar >> task_validar >> task_notificar

