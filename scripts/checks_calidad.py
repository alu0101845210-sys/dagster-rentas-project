import pandas as pd
from dagster import asset_check, AssetCheckResult, MetadataValue

@asset_check(asset="datos_renta")
def check_columnas_obligatorias(context, datos_renta):
    """Verifica que todas las columnas necesarias están presentes"""
    columnas_requeridas = ['territorio', 'codigo', 'anio', 'tipo_renta', 'porcentaje']
    columnas_faltantes = [col for col in columnas_requeridas if col not in datos_renta.columns]
    passed = len(columnas_faltantes) == 0
    
    return AssetCheckResult(
        passed=passed,
        metadata={
            "columnas_faltantes": MetadataValue.text(str(columnas_faltantes))
        }
    )

@asset_check(asset="islas_data")
def check_valores_nulos(context, islas_data):
    """Verifica que no hay valores nulos en columnas críticas"""
    total_nulos = islas_data[['territorio', 'anio', 'tipo_renta', 'porcentaje']].isnull().sum().sum()
    passed = total_nulos == 0
    
    return AssetCheckResult(
        passed=passed,
        metadata={
            "total_nulos": MetadataValue.int(total_nulos)
        }
    )

@asset_check(asset="islas_data")
def check_rango_porcentajes(context, islas_data):
    """Verifica que los porcentajes están entre 0 y 100"""
    valores_fuera = islas_data[(islas_data['porcentaje'] < 0) | (islas_data['porcentaje'] > 100)]
    passed = len(valores_fuera) == 0
    
    return AssetCheckResult(
        passed=passed,
        metadata={
            "valores_fuera_rango": MetadataValue.int(len(valores_fuera))
        }
    )