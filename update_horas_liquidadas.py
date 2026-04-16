"""
update_horas_liquidadas.py
─────────────────────────────────────────────────────────────
Conecta a Snowflake, ejecuta el query de horas liquidadas,
hace UPSERT contra el CSV existente y guarda el resultado.

Claves de upsert:
  PML_IDENTIFICACION + PML_FECHA_INICIO_MARCACION + PML_FECHA_FIN_MARCACION

Secrets requeridos (GitHub Actions):
  SNOWFLAKE_USER, SNOWFLAKE_PASSWORD
─────────────────────────────────────────────────────────────
"""

import os
import pandas as pd
import snowflake.connector
from pathlib import Path
from datetime import datetime

# ─── CONFIGURACIÓN SNOWFLAKE ─────────────────────────────
SNOWFLAKE_CONFIG = {
    "account":   "rs26844.us-east-2.aws",
    "user":      os.environ["SNOWFLAKE_USER"],
    "password":  os.environ["SNOWFLAKE_PASSWORD"],
    "warehouse": "WH_ANALISTA",
    "database":  "DB_TALENTOTRANSFORMACIONYAPRENDIZAJEORGANIZACIONAL",
    "schema":    "PUBLIC",
    "role":      "ROL_LECTURA",
}

# ─── RUTA DEL CSV ─────────────────────────────────────────
CSV_PATH = Path("data/horas_liquidadas.csv")

# ─── COLUMNAS CLAVE PARA UPSERT ──────────────────────────
UPSERT_KEYS = [
    "PML_IDENTIFICACION",
    "PML_FECHA_INICIO_MARCACION",
    "PML_FECHA_FIN_MARCACION",
]

# ─── QUERY ────────────────────────────────────────────────
QUERY = """
SELECT 
    t.*,
    DATEDIFF(
        'SECOND',
        t."PML_FECHA_INICIO_MARCACION",
        t."PML_FECHA_FIN_MARCACION"
    ) / 3600 AS HORAS_REGISTRO,
    DATE_TRUNC('MONTH', t."PML_FECHA_LABOR") AS MES,
    SUM(
        DATEDIFF(
            'SECOND',
            t."PML_FECHA_INICIO_MARCACION",
            t."PML_FECHA_FIN_MARCACION"
        ) / 3600
    ) OVER (
        PARTITION BY 
            t."PML_IDENTIFICACION", 
            DATE_TRUNC('MONTH', t."PML_FECHA_LABOR")
    ) AS HORAS_MES_CEDULA
FROM DB_TALENTOTRANSFORMACIONYAPRENDIZAJEORGANIZACIONAL.PUBLIC.TTA_PORTAL_MARCACION_LIQUIDADA t
WHERE t."PML_FECHA_INICIO_MARCACION" IS NOT NULL
  AND t."PML_FECHA_FIN_MARCACION" IS NOT NULL
ORDER BY 
    t."PML_IDENTIFICACION",
    MES,
    t."PML_FECHA_LABOR"
"""


def fetch_from_snowflake() -> pd.DataFrame:
    """Conecta a Snowflake y retorna el DataFrame con los datos frescos."""
    print(f"[{datetime.now():%H:%M:%S}] Conectando a Snowflake...")
    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    try:
        print(f"[{datetime.now():%H:%M:%S}] Ejecutando query...")
        cur = conn.cursor()
        cur.execute(QUERY)
        df = cur.fetch_pandas_all()
        print(f"[{datetime.now():%H:%M:%S}] Registros obtenidos: {len(df):,}")
        return df
    finally:
        conn.close()


def upsert_csv(df_new: pd.DataFrame) -> pd.DataFrame:
    """
    Lee el CSV existente (si existe) y aplica upsert:
    - Registros con misma clave → se actualizan
    - Registros nuevos → se agregan
    """
    if CSV_PATH.exists():
        print(f"[{datetime.now():%H:%M:%S}] Leyendo CSV existente...")
        df_old = pd.read_csv(CSV_PATH, low_memory=False)
        print(f"  → Registros existentes: {len(df_old):,}")

        # Asegurar mismos tipos en columnas clave para merge correcto
        for col in UPSERT_KEYS:
            df_old[col] = df_old[col].astype(str)
            df_new[col] = df_new[col].astype(str)

        # Marcar registros viejos que NO están en los nuevos (para conservar)
        df_merged = df_old.merge(
            df_new[UPSERT_KEYS],
            on=UPSERT_KEYS,
            how="left",
            indicator=True,
        )
        df_solo_viejos = df_merged[df_merged["_merge"] == "left_only"].drop(
            columns=["_merge"]
        )

        # Combinar: registros exclusivos del CSV viejo + todos los nuevos
        df_result = pd.concat([df_solo_viejos, df_new], ignore_index=True)
        
        nuevos = len(df_new) - (len(df_old) - len(df_solo_viejos))
        actualizados = len(df_old) - len(df_solo_viejos)
        print(f"  → Actualizados: {actualizados:,} | Nuevos: {nuevos:,}")
    else:
        print(f"[{datetime.now():%H:%M:%S}] CSV no existe, creando desde cero...")
        df_result = df_new

    return df_result


def main():
    print("=" * 60)
    print("  ACTUALIZACIÓN HORAS LIQUIDADAS - Snowflake → CSV")
    print("=" * 60)

    # 1. Obtener datos de Snowflake
    df_new = fetch_from_snowflake()

    # 2. Upsert contra CSV existente
    df_result = upsert_csv(df_new)

    # 3. Guardar CSV
    CSV_PATH.parent.mkdir(parents=True, exist_ok=True)
    df_result.to_csv(CSV_PATH, index=False, encoding="utf-8-sig")
    print(f"[{datetime.now():%H:%M:%S}] CSV guardado: {CSV_PATH}")
    print(f"  → Total registros: {len(df_result):,}")
    print("=" * 60)


if __name__ == "__main__":
    main()
