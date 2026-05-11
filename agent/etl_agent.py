"""
PI Data Engineer Challenge 2026 — Nivel 3 (Opción G)
Agente IA: LangChain + Ollama — consultas en lenguaje natural sobre SQL Server

Uso:
    python agent/etl_agent.py

Variables de entorno opcionales:
    OLLAMA_MODEL      — modelo Ollama a usar (default: llama3.2:3b)
    OLLAMA_BASE_URL   — URL de Ollama       (default: http://localhost:11434)
    SQL_SERVER_HOST   — host SQL Server     (default: 127.0.0.1)
    SQL_SERVER_PASS   — password SA         (default: P@ssword2026!)
"""

# ── Workaround: pydantic 2.x + Python 3.13 cuelga importlib.metadata ────────
import os
os.environ.setdefault("PYDANTIC_DISABLE_PLUGINS", "1")

import json
import pymssql
from langchain_ollama import ChatOllama
from langchain_core.messages import HumanMessage, SystemMessage

# ── Configuración ─────────────────────────────────────────────────────────────
OLLAMA_MODEL    = os.getenv("OLLAMA_MODEL",    "llama3.2:3b")
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
SQL_HOST        = os.getenv("SQL_SERVER_HOST", "127.0.0.1")
SQL_PASS        = os.getenv("SQL_SERVER_PASS", "P@ssword2026!")
SQL_DB          = os.getenv("SQL_SERVER_DB",   "Testing_ETL")


# ── Conexión SQL Server ───────────────────────────────────────────────────────
def get_conn():
    return pymssql.connect(
        server=SQL_HOST, port=1433,
        user="sa", password=SQL_PASS,
        database=SQL_DB, timeout=15,
    )


# ── Herramientas disponibles para el agente ───────────────────────────────────
TOOLS = {
    "contar_registros": {
        "desc": "Cuenta el total de registros en dbo.Unificado",
        "sql":  "SELECT COUNT(*) AS total FROM dbo.Unificado",
    },
    "verificar_duplicados": {
        "desc": "Verifica si hay duplicados en la tabla (ID + MUESTRA + RESULTADO)",
        "sql": """
            SELECT COUNT(*) AS grupos_duplicados
            FROM (
                SELECT ID, MUESTRA, RESULTADO, COUNT(*) AS cnt
                FROM dbo.Unificado
                GROUP BY ID, MUESTRA, RESULTADO
                HAVING COUNT(*) > 1
            ) d
        """,
    },
    "distribucion_resultados": {
        "desc": "Muestra la distribución de valores en la columna RESULTADO",
        "sql": """
            SELECT TOP 10 RESULTADO, COUNT(*) AS total
            FROM dbo.Unificado
            GROUP BY RESULTADO
            ORDER BY total DESC
        """,
    },
    "ultimos_logs": {
        "desc": "Muestra los últimos 5 registros del log de ejecución del ETL",
        "sql": """
            SELECT TOP 5
                log_id, proceso, filas_insertadas,
                filas_duplicadas_omitidas, estado,
                CONVERT(VARCHAR, fecha_ejecucion, 120) AS fecha
            FROM dbo.ETL_Logs
            ORDER BY log_id DESC
        """,
    },
    "muestras_por_resultado": {
        "desc": "Cuenta cuántas muestras únicas hay por cada tipo de resultado",
        "sql": """
            SELECT RESULTADO, COUNT(DISTINCT MUESTRA) AS muestras_unicas
            FROM dbo.Unificado
            GROUP BY RESULTADO
            ORDER BY muestras_unicas DESC
        """,
    },
}


def run_tool(tool_name: str) -> str:
    """Ejecuta la herramienta SQL y retorna el resultado como string."""
    if tool_name not in TOOLS:
        return f"Herramienta '{tool_name}' no encontrada."
    try:
        conn = get_conn()
        cur  = conn.cursor(as_dict=True)
        cur.execute(TOOLS[tool_name]["sql"])
        rows = cur.fetchall()
        conn.close()
        return json.dumps(rows, default=str, ensure_ascii=False, indent=2)
    except Exception as e:
        return f"Error al ejecutar query: {e}"


# ── System prompt ─────────────────────────────────────────────────────────────
SYSTEM_PROMPT = f"""Eres un asistente de datos para un pipeline ETL de laboratorio.
Tienes acceso a una base de datos SQL Server con resultados de análisis clínicos.

Herramientas disponibles (responde SOLO con el nombre exacto de la herramienta cuando necesites datos):
{chr(10).join(f'- {k}: {v["desc"]}' for k, v in TOOLS.items())}

Flujo:
1. Si la pregunta requiere datos, responde ÚNICAMENTE con el nombre de la herramienta.
2. Cuando recibas los datos, analízalos y responde en español de forma clara y concisa.
3. Si la pregunta no requiere herramientas, responde directamente.
"""


# ── Loop del agente ───────────────────────────────────────────────────────────
def ask_agent(question: str, llm: ChatOllama) -> str:
    """Loop ReAct simple: pregunta → herramienta (si aplica) → respuesta final."""
    messages = [
        SystemMessage(content=SYSTEM_PROMPT),
        HumanMessage(content=question),
    ]

    # Ronda 1: el LLM decide si necesita herramienta
    response = llm.invoke(messages)
    reply    = response.content.strip()

    # Si el LLM eligió una herramienta (responde con el nombre exacto)
    if reply in TOOLS:
        print(f"  → Usando herramienta: [{reply}]")
        tool_result = run_tool(reply)
        messages.append(response)
        messages.append(HumanMessage(content=f"Resultado de la herramienta:\n{tool_result}"))
        # Ronda 2: respuesta final con los datos
        final = llm.invoke(messages)
        return final.content.strip()

    return reply


# ── Demo con preguntas de ejemplo ─────────────────────────────────────────────
DEMO_QUESTIONS = [
    "¿Cuántos registros hay en total en la base de datos?",
    "¿Hay duplicados en la tabla de resultados?",
    "¿Cuáles son los resultados más frecuentes?",
    "¿Cuándo fue la última vez que se ejecutó el ETL y cuántas filas procesó?",
]


def main():
    print("=" * 60)
    print("  PI Data Engineer — Agente IA (LangChain + Ollama)")
    print(f"  Modelo: {OLLAMA_MODEL}  |  BD: {SQL_DB}@{SQL_HOST}")
    print("=" * 60)

    # Verificar conexión a SQL Server
    try:
        conn = get_conn()
        conn.close()
        print("✓ Conexión a SQL Server OK\n")
    except Exception as e:
        print(f"✗ No se pudo conectar a SQL Server: {e}")
        print("  Asegúrate de que el container pi_sqlserver esté corriendo.")
        return

    # Inicializar LLM
    try:
        llm = ChatOllama(model=OLLAMA_MODEL, base_url=OLLAMA_BASE_URL, temperature=0)
        print(f"✓ Ollama conectado: {OLLAMA_MODEL}\n")
    except Exception as e:
        print(f"✗ No se pudo conectar a Ollama: {e}")
        return

    # Correr preguntas de demo
    for i, question in enumerate(DEMO_QUESTIONS, 1):
        print(f"[{i}/{len(DEMO_QUESTIONS)}] {question}")
        try:
            answer = ask_agent(question, llm)
            print(f"  Respuesta: {answer}\n")
        except Exception as e:
            print(f"  Error: {e}\n")

    # Modo interactivo opcional
    print("-" * 60)
    print("Modo interactivo (escribe 'salir' para terminar):")
    while True:
        try:
            user_input = input("\n> ").strip()
            if user_input.lower() in ("salir", "exit", "q"):
                break
            if not user_input:
                continue
            answer = ask_agent(user_input, llm)
            print(f"  {answer}")
        except KeyboardInterrupt:
            break

    print("\n¡Hasta luego!")


if __name__ == "__main__":
    main()
