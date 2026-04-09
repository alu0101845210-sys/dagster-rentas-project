import pandas as pd
from dagster import asset, asset_check, AssetCheckResult, MetadataValue

@asset
def datos_renta():
    """Carga los datos de renta"""
    df = pd.read_csv('data/distribucion-renta-canarias.csv', sep=',')
    df = df.rename(columns={
        'TERRITORIO#es': 'territorio',
        'TERRITORIO_CODE': 'codigo',
        'TIME_PERIOD#es': 'anio',
        'MEDIDAS#es': 'tipo_renta',
        'OBS_VALUE': 'porcentaje'
    })
    df['anio'] = df['anio'].astype(int)
    print(f"✅ Datos cargados: {len(df)} filas")
    return df

@asset
def islas_data(datos_renta):
    """Filtra solo las islas (códigos que empiezan por ES7)"""
    df_islas = datos_renta[
        datos_renta['codigo'].astype(str).str.startswith('ES7', na=False)
    ].copy()
    print(f"✅ Islas encontradas: {df_islas['territorio'].nunique()}")
    return df_islas

@asset_check(asset=islas_data)
def check_numero_islas(context, islas_data):
    """Verifica que hay exactamente 8 islas"""
    num_islas = islas_data['territorio'].nunique()
    passed = num_islas == 8
    
    return AssetCheckResult(
        passed=passed,
        metadata={
            "islas_encontradas": MetadataValue.int(num_islas),
            "islas_esperadas": MetadataValue.int(8)
        }
    )