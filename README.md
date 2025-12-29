# Gerenciadores de Contexto: Jornada do Python Básico ao Airflow

Este repositório apresenta uma progressão didática de conceitos Python, desde operações básicas até a criação de pipelines ETL completos usando Apache Airflow. Cada exemplo adiciona um novo conceito, construindo conhecimento de forma incremental.

## 📊 Visão Geral da Progressão

```mermaid
graph TD
    A[exemplo_00<br/>Funções Básicas] --> B[exemplo_01<br/>Context Managers]
    B --> C[exemplo_02<br/>Processamento Paralelo]
    C --> D[exemplo_03<br/>Manipulação de Arquivos]
    D --> E[exemplo_04<br/>APIs HTTP]
    E --> F[exemplo_05<br/>Banco de Dados]
    F --> G[exemplo_06<br/>Pipeline ETL Básico]
    G --> H[exemplo_07<br/>Agendamento]
    H --> I[exemplo_08<br/>Conceito de DAG]
    I --> J[exemplo_09<br/>Airflow Básico]
    J --> K[exemplo_10<br/>ETL Completo com Airflow]
    
    style A fill:#e1f5ff
    style B fill:#e1f5ff
    style C fill:#e1f5ff
    style D fill:#fff4e1
    style E fill:#fff4e1
    style F fill:#fff4e1
    style G fill:#ffe1f5
    style H fill:#ffe1f5
    style I fill:#ffe1f5
    style J fill:#e1ffe1
    style K fill:#e1ffe1
```

**Legenda:**
- 🔵 **Azul**: Fundamentos Python
- 🟡 **Amarelo**: Trabalhando com Dados
- 🟣 **Rosa**: Pipelines ETL
- 🟢 **Verde**: Apache Airflow

## 📚 Estrutura dos Exemplos

### Fundamentos Python

#### `exemplo_00.py` - Funções Básicas
**Conceitos introduzidos:**
- Definição de funções em Python
- Parâmetros e retorno de valores
- Chamada de funções
- Operações matemáticas básicas

**O que você aprende:**
- Como criar e usar funções simples
- Estrutura básica de um programa Python

---

#### `exemplo_01.py` - Context Managers e Tratamento de Erros
**Conceitos introduzidos:**
- Context managers (`with` statement)
- Tratamento de exceções (`try/except`)
- `contextlib.suppress()` para suprimir exceções
- Boas práticas de tratamento de erros

**O que você aprende:**
- Como gerenciar recursos e exceções de forma segura
- Diferença entre diferentes abordagens de tratamento de erros

---

#### `exemplo_02.py` - Processamento Paralelo
**Conceitos introduzidos:**
- `ThreadPoolExecutor` para execução paralela
- Processamento sequencial vs paralelo
- `as_completed()` para coletar resultados
- Medição de performance

**O que você aprende:**
- Como paralelizar tarefas para melhorar performance
- Quando usar processamento paralelo

**Fluxo de Execução:**

```mermaid
graph LR
    subgraph Sequencial["Processamento Sequencial"]
        S1[Tarefa 1] --> S2[Tarefa 2]
        S2 --> S3[Tarefa 3]
        S3 --> S4[Tarefa 4]
        S4 --> S5[Tarefa 5]
    end
    
    subgraph Paralelo["Processamento Paralelo"]
        P1[Tarefa 1]
        P2[Tarefa 2]
        P3[Tarefa 3]
        P4[Tarefa 4]
        P5[Tarefa 5]
        P1 & P2 & P3 & P4 & P5 --> Coletor[ThreadPoolExecutor<br/>Coleta Resultados]
    end
    
    style Sequencial fill:#ffcccc
    style Paralelo fill:#ccffcc
```

---

### Trabalhando com Dados

#### `exemplo_03.py` - Manipulação de Arquivos
**Conceitos introduzidos:**
- Leitura e escrita de arquivos JSON
- Uso de `pathlib.Path` para manipulação de caminhos
- Context managers para arquivos
- Encoding UTF-8

**O que você aprende:**
- Como persistir e recuperar dados de arquivos
- Boas práticas para manipulação de arquivos

---

#### `exemplo_04.py` - Integração com APIs HTTP
**Conceitos introduzidos:**
- Biblioteca `requests` para requisições HTTP
- Tratamento de erros em chamadas de API
- Parsing de respostas JSON
- Timeout e validação de status HTTP

**O que você aprende:**
- Como consumir APIs REST
- Tratamento robusto de erros em requisições HTTP

**Fluxo de Requisição HTTP:**

```mermaid
sequenceDiagram
    participant App as Aplicação Python
    participant API as API Externa
    
    App->>API: GET /users/1
    API-->>App: Response (200 OK)
    App->>App: Validar Status
    App->>App: Parse JSON
    App->>App: Processar Dados
    
    alt Erro na Requisição
        API-->>App: Response (4xx/5xx)
        App->>App: Tratar Exceção
        App->>App: Log de Erro
    end
```

---

#### `exemplo_05.py` - Banco de Dados
**Conceitos introduzidos:**
- Conexão com SQLite
- Context managers personalizados
- Operações CRUD (Create, Read, Update, Delete)
- Transações e rollback

**O que você aprende:**
- Como interagir com bancos de dados relacionais
- Gerenciamento seguro de conexões de banco

**Fluxo de Operações CRUD:**

```mermaid
graph TD
    Start[Iniciar Context Manager] --> Connect[Conectar ao Banco]
    Connect --> Create{Criar Tabela?}
    Create -->|Sim| CreateTable[CREATE TABLE]
    Create -->|Não| Insert
    CreateTable --> Insert[INSERT Dados]
    Insert --> Select[SELECT Dados]
    Select --> Commit{Sucesso?}
    Commit -->|Sim| CommitTx[COMMIT]
    Commit -->|Não| Rollback[ROLLBACK]
    CommitTx --> Close[Fechar Conexão]
    Rollback --> Close
    Close --> End[Fim]
    
    style Start fill:#e1f5ff
    style Commit fill:#fff4e1
    style CommitTx fill:#ccffcc
    style Rollback fill:#ffcccc
```

---

### Pipelines ETL

#### `exemplo_06.py` - Pipeline ETL Básico
**Conceitos introduzidos:**
- Padrão ETL (Extract, Transform, Load)
- Separação de responsabilidades
- Pipeline sequencial de processamento
- Transformação de dados

**O que você aprende:**
- Estrutura básica de um pipeline de dados
- Como organizar código em etapas de ETL

**Fluxo do Pipeline ETL:**

```mermaid
graph LR
    subgraph Extract["EXTRACT<br/>Extrair"]
        API[API Externa] --> DadosBrutos[Dados Brutos<br/>JSON]
    end
    
    subgraph Transform["TRANSFORM<br/>Transformar"]
        DadosBrutos --> Processar[Processar Dados]
        Processar --> Normalizar[Normalizar]
        Normalizar --> Validar[Validar]
        Validar --> DadosProcessados[Dados Processados]
    end
    
    subgraph Load["LOAD<br/>Carregar"]
        DadosProcessados --> Arquivo[Salvar em Arquivo<br/>JSON]
    end
    
    Extract --> Transform
    Transform --> Load
    
    style Extract fill:#e1f5ff
    style Transform fill:#fff4e1
    style Load fill:#ffe1f5
```

---

#### `exemplo_07.py` - Agendamento de Tarefas
**Conceitos introduzidos:**
- Biblioteca `schedule` para agendamento
- Execução periódica de tarefas
- Múltiplas tarefas com diferentes intervalos
- Logging de execuções

**O que você aprende:**
- Como automatizar execução de tarefas
- Agendamento de processos recorrentes

**Sistema de Agendamento:**

```mermaid
graph TD
    Start[Iniciar Agendador] --> Loop[Loop Principal]
    Loop --> Check{Verificar Agendamentos}
    Check -->|Tarefa 1<br/>A cada 5s| Task1[Processar Dados]
    Check -->|Tarefa 2<br/>A cada 30s| Task2[Limpar Arquivos]
    Task1 --> Log1[Log Execução]
    Task2 --> Log2[Log Execução]
    Log1 --> Wait[Esperar 1 segundo]
    Log2 --> Wait
    Wait --> Check
    
    style Start fill:#e1f5ff
    style Task1 fill:#ccffcc
    style Task2 fill:#ffcccc
```

---

#### `exemplo_08.py` - Conceito de DAG
**Conceitos introduzidos:**
- DAG (Directed Acyclic Graph)
- Classes `Task` e `DAG`
- Dependências entre tarefas
- Execução ordenada respeitando dependências

**O que você aprende:**
- Conceito fundamental do Airflow
- Como gerenciar dependências entre tarefas

**Estrutura do DAG:**

```mermaid
graph TD
    Extract[extract<br/>Extrair Dados] --> Transform[transform<br/>Transformar Dados]
    Transform --> Load[load<br/>Carregar Dados]
    Load --> Notify[notify<br/>Enviar Notificação]
    
    style Extract fill:#e1f5ff
    style Transform fill:#fff4e1
    style Load fill:#ffe1f5
    style Notify fill:#ccffcc
```

**Ordem de Execução:**
1. `extract` executa primeiro (sem dependências)
2. `transform` aguarda `extract` completar
3. `load` aguarda `transform` completar
4. `notify` aguarda `load` completar

---

### Apache Airflow

#### `exemplo_09.py` - Airflow Básico
**Conceitos introduzidos:**
- Criação de DAG no Airflow
- `PythonOperator` para executar funções Python
- `BashOperator` para executar comandos shell
- XCom para passar dados entre tarefas
- Configuração de schedule e argumentos padrão

**O que você aprende:**
- Primeiros passos com Apache Airflow
- Como criar um DAG simples
- Comunicação entre tarefas

**DAG do Airflow:**

```mermaid
graph TD
    Extract[extract<br/>PythonOperator] -->|XCom| Transform[transform<br/>PythonOperator]
    Transform -->|XCom| Load[load<br/>PythonOperator]
    Load --> Notify[notify<br/>BashOperator]
    
    Extract -.->|Dados Extraídos| XCom1[(XCom Store)]
    Transform -.->|Dados Transformados| XCom2[(XCom Store)]
    
    style Extract fill:#e1f5ff
    style Transform fill:#fff4e1
    style Load fill:#ffe1f5
    style Notify fill:#ccffcc
    style XCom1 fill:#f0f0f0
    style XCom2 fill:#f0f0f0
```

**Características:**
- **Schedule**: Executa diariamente (`timedelta(days=1)`)
- **XCom**: Passa dados entre tarefas Python
- **Operators**: Mistura PythonOperator e BashOperator

---

#### `exemplo_10.py` - Pipeline ETL Completo com Airflow
**Conceitos introduzidos:**
- Pipeline ETL completo em produção
- Integração com PostgreSQL usando `PostgresHook`
- Validação de dados
- Tratamento de erros e retries
- Configurações avançadas de DAG
- Tags e documentação

**O que você aprende:**
- Como criar um pipeline ETL robusto e pronto para produção
- Integração com bancos de dados relacionais
- Boas práticas de engenharia de dados

**Pipeline ETL Completo:**

```mermaid
graph TD
    Start[Início do DAG<br/>@daily] --> Extract[extrair_dados<br/>PythonOperator<br/>API Externa]
    
    Extract -->|Dados JSON| Transform[transformar_dados<br/>PythonOperator<br/>Normalização]
    
    Transform -->|Dados Processados| Load[carregar_dados<br/>PythonOperator<br/>PostgreSQL]
    
    Load -->|Conexão DB| Validate[validar_dados<br/>PythonOperator<br/>Verificação]
    
    Validate -->|Validação OK| Notify[notificar_sucesso<br/>BashOperator]
    
    Validate -->|Erro| Retry{Retry<br/>2 tentativas}
    Retry -->|Sucesso| Notify
    Retry -->|Falha| Fail[Falha do DAG]
    
    subgraph Database["PostgreSQL"]
        Load --> CreateTable[CREATE TABLE IF NOT EXISTS]
        Load --> Insert[INSERT/UPDATE<br/>ON CONFLICT]
    end
    
    style Start fill:#e1f5ff
    style Extract fill:#fff4e1
    style Transform fill:#fff4e1
    style Load fill:#ffe1f5
    style Validate fill:#ffffcc
    style Notify fill:#ccffcc
    style Fail fill:#ffcccc
    style Database fill:#e1e1ff
```

**Fluxo de Dados Detalhado:**

```mermaid
sequenceDiagram
    participant Airflow as Airflow Scheduler
    participant API as API Externa
    participant Transform as Transformação
    participant Postgres as PostgreSQL
    participant Validate as Validação
    
    Airflow->>API: GET /users
    API-->>Airflow: JSON Response
    Airflow->>Transform: Processar Dados
    Transform-->>Airflow: Dados Normalizados
    Airflow->>Postgres: CREATE TABLE
    Airflow->>Postgres: INSERT/UPDATE
    Postgres-->>Airflow: Confirmação
    Airflow->>Validate: COUNT registros
    Validate-->>Airflow: Total carregado
    Airflow->>Airflow: Notificar Sucesso
```

**Recursos Avançados:**
- ✅ Retries automáticos (2 tentativas)
- ✅ Validação de dados após carregamento
- ✅ Upsert (INSERT ON CONFLICT UPDATE)
- ✅ Logging detalhado
- ✅ Tratamento de erros robusto

---

## 🚀 Como Usar

### Pré-requisitos

```bash
# Instalar dependências básicas
pip install requests schedule

# Para os exemplos de Airflow (09 e 10)
pip install apache-airflow
pip install apache-airflow-providers-postgres
```

### Executando os Exemplos

```bash
# Executar exemplo individual
python exemplo_00.py

# Para exemplos do Airflow, você precisa ter o Airflow configurado
# Coloque os arquivos exemplo_09.py e exemplo_10.py na pasta dags/ do Airflow
```

## 📊 Mapa de Conceitos e Dependências

```mermaid
mindmap
  root((Jornada Python<br/>ao Airflow))
    Fundamentos
      Funções Básicas
      Context Managers
      Tratamento de Erros
      Processamento Paralelo
    Trabalhando com Dados
      Arquivos JSON
      APIs HTTP
      Banco de Dados
        SQLite
        PostgreSQL
        CRUD Operations
    Pipelines ETL
      Extract
      Transform
      Load
      Agendamento
      DAG Conceitual
    Apache Airflow
      DAG Básico
        PythonOperator
        BashOperator
        XCom
      Pipeline Completo
        PostgresHook
        Validação
        Retries
        Produção
```

## 🔄 Comparação: ETL Simples vs ETL com Airflow

```mermaid
graph TB
    subgraph Simples["ETL Simples (exemplo_06)"]
        S1[extract] --> S2[transform]
        S2 --> S3[load]
        S3 --> S4[Execução Manual]
    end
    
    subgraph Airflow["ETL com Airflow (exemplo_10)"]
        A1[extrair_dados] --> A2[transformar_dados]
        A2 --> A3[carregar_dados]
        A3 --> A4[validar_dados]
        A4 --> A5[notificar_sucesso]
        A5 --> A6[Agendamento Automático<br/>Retries<br/>Monitoramento]
    end
    
    style Simples fill:#ffe1f5
    style Airflow fill:#e1ffe1
```

## 🎯 Objetivos de Aprendizado

```mermaid
graph LR
    A[Python Básico] --> B[Manipulação de Dados]
    B --> C[Pipelines ETL]
    C --> D[Airflow Profissional]
    
    A --> A1[Funções<br/>Context Managers<br/>Paralelismo]
    B --> B1[Arquivos<br/>APIs<br/>Bancos de Dados]
    C --> C1[ETL Básico<br/>Agendamento<br/>DAGs]
    D --> D1[Airflow<br/>Produção<br/>Monitoramento]
    
    style A fill:#e1f5ff
    style B fill:#fff4e1
    style C fill:#ffe1f5
    style D fill:#e1ffe1
```

Ao final desta jornada, você será capaz de:

- ✅ Criar funções Python robustas com tratamento de erros
- ✅ Trabalhar com arquivos e APIs externas
- ✅ Interagir com bancos de dados relacionais
- ✅ Construir pipelines ETL completos
- ✅ Agendar e automatizar tarefas
- ✅ Criar DAGs no Apache Airflow
- ✅ Implementar pipelines de dados prontos para produção

## 📝 Notas Importantes

```mermaid
graph TD
    subgraph Requisitos["Requisitos por Exemplo"]
        E0[exemplo_00-02<br/>Python puro] --> R0[Nenhum]
        E3[exemplo_03<br/>Arquivos] --> R3[pathlib]
        E4[exemplo_04<br/>API] --> R4[requests<br/>Internet]
        E5[exemplo_05<br/>DB] --> R5[sqlite3<br/>Cria arquivo .db]
        E6[exemplo_06<br/>ETL] --> R6[requests]
        E7[exemplo_07<br/>Schedule] --> R7[schedule<br/>Executa 60s]
        E8[exemplo_08<br/>DAG] --> R8[Python puro]
        E9[exemplo_09<br/>Airflow] --> R9[Airflow instalado]
        E10[exemplo_10<br/>ETL Completo] --> R10[Airflow + PostgreSQL<br/>Conexão configurada]
    end
    
    style R0 fill:#ccffcc
    style R4 fill:#ffffcc
    style R5 fill:#ffffcc
    style R7 fill:#ffffcc
    style R9 fill:#ffcccc
    style R10 fill:#ffcccc
```

**Detalhes:**
- **exemplo_04**: Requer conexão com internet para acessar a API
- **exemplo_05**: Cria um arquivo `exemplo.db` localmente
- **exemplo_07**: Executa por 60 segundos como demonstração
- **exemplo_09 e 10**: Requerem instalação e configuração do Airflow
- **exemplo_10**: Requer configuração de conexão PostgreSQL no Airflow (`postgres_default`)

## 🏗️ Arquitetura Completa (exemplo_10)

```mermaid
graph TB
    subgraph Airflow["Apache Airflow"]
        Scheduler[Scheduler]
        WebUI[Web UI]
        MetadataDB[(Metadata DB)]
        Scheduler --> MetadataDB
        WebUI --> MetadataDB
    end
    
    subgraph DAG["DAG: pipeline_etl_completo"]
        T1[extrair_dados]
        T2[transformar_dados]
        T3[carregar_dados]
        T4[validar_dados]
        T5[notificar_sucesso]
        T1 --> T2 --> T3 --> T4 --> T5
    end
    
    subgraph External["Sistemas Externos"]
        API[API Externa<br/>JSONPlaceholder]
        Postgres[(PostgreSQL<br/>Data Warehouse)]
    end
    
    Scheduler --> DAG
    T1 -->|HTTP GET| API
    API -->|JSON| T2
    T3 -->|PostgresHook| Postgres
    T4 -->|SELECT COUNT| Postgres
    
    style Airflow fill:#e1ffe1
    style DAG fill:#fff4e1
    style External fill:#e1f5ff
```

## 🔧 Configuração do Airflow (para exemplos 09 e 10)

```bash
# Inicializar banco de dados do Airflow
airflow db init

# Criar usuário admin
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Configurar conexão PostgreSQL (via UI ou CLI)
# Airflow UI: Admin > Connections > Add
# Connection ID: postgres_default
# Connection Type: Postgres
# Host: localhost
# Schema: seu_database
# Login: seu_usuario
# Password: sua_senha
# Port: 5432
```

## 📚 Recursos Adicionais

- [Documentação do Python](https://docs.python.org/3/)
- [Documentação do Airflow](https://airflow.apache.org/docs/)
- [Context Managers em Python](https://docs.python.org/3/library/contextlib.html)
- [ThreadPoolExecutor](https://docs.python.org/3/library/concurrent.futures.html)

## 👨‍💻 Autor

Criado como material didático para engenharia de dados, demonstrando a progressão de conceitos Python até pipelines ETL profissionais com Apache Airflow.

---

**Última atualização:** 2024
