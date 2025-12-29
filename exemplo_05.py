import sqlite3
from contextlib import contextmanager
from typing import List, Tuple

# trabalhando com banco de dados

@contextmanager
def conectar_banco(caminho_db: str):
    """Context manager para conexão com banco de dados"""
    conn = sqlite3.connect(caminho_db)
    conn.row_factory = sqlite3.Row  # permite acesso por nome de coluna
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

# criando tabela e inserindo dados
with conectar_banco("exemplo.db") as conn:
    cursor = conn.cursor()
    
    # criando tabela
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS usuarios (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nome TEXT NOT NULL,
            email TEXT UNIQUE NOT NULL
        )
    """)
    
    # inserindo dados
    usuarios = [
        ("João Silva", "joao@email.com"),
        ("Maria Santos", "maria@email.com"),
        ("Pedro Costa", "pedro@email.com")
    ]
    cursor.executemany("INSERT OR IGNORE INTO usuarios (nome, email) VALUES (?, ?)", usuarios)
    
    # consultando dados
    cursor.execute("SELECT * FROM usuarios")
    resultados: List[Tuple] = cursor.fetchall()
    
    print("Usuários cadastrados:")
    for row in resultados:
        print(f"ID: {row['id']}, Nome: {row['nome']}, Email: {row['email']}")

