# Ejemplos de Uso de Subagentes

Esta guía contiene ejemplos prácticos de cómo usar los subagentes en diferentes escenarios.

## Ejemplo 1: Crear un Pipeline ETL Completo

### Escenario
Necesitas crear un pipeline que:
1. Lea archivos CSV de S3 diariamente
2. Valide los datos con Pydantic
3. Transforme con Pandas
4. Cargue a Redshift
5. Incluya logging completo en español

### Subagentes a Usar
- Airflow DAG Expert
- AWS Integration Expert
- Pydantic Schema Expert
- Pandas Transform Expert
- Loguru Logger Expert

### Prompt para Claude Code

```markdown
[Copiar contenido de estos archivos:
- subagents/airflow/airflow-dag-expert.md
- subagents/aws/aws-integration-expert.md
- subagents/pydantic/pydantic-schema-expert.md
- subagents/pandas/pandas-transform-expert.md
- subagents/logging/loguru-logger-expert.md]

---

Necesito crear un DAG de Airflow que:

1. Se ejecute diariamente a las 2 AM
2. Lea archivos CSV desde S3 (bucket: mi-bucket, prefix: datos/ventas/)
3. Valide que cada fila tenga:
   - id: entero positivo
   - fecha: datetime no futuro
   - monto: float >= 0
   - categoria: una de ['A', 'B', 'C']
4. Transforme los datos:
   - Eliminar duplicados
   - Imputar valores nulos en 'monto' con la mediana
   - Agregar por categoría y fecha
5. Cargue los resultados a Redshift
6. Incluya logging detallado en español con loguru

Por favor, incluye:
- Modelo Pydantic para validación
- Manejo robusto de errores
- Retries configurados
- Optimización de memoria para archivos grandes
```

### Resultado Esperado
Un DAG completo con todos los componentes integrados.

---

## Ejemplo 2: Optimizar Código Existente

### Escenario
Tienes código que procesa DataFrames grandes pero es lento y usa mucha memoria.

### Subagentes a Usar
- Pandas Transform Expert
- Data Science Code Reviewer

### Código Existente (ejemplo)
```python
import pandas as pd

df = pd.read_csv('datos_grandes.csv')

# Procesar fila por fila (LENTO)
for index, row in df.iterrows():
    if row['valor'] > 100:
        df.loc[index, 'categoria'] = 'Alto'
    else:
        df.loc[index, 'categoria'] = 'Bajo'

# Agregar
resultado = df.groupby('categoria').sum()
```

### Prompt para Claude Code

```markdown
[Copiar contenido de:
- subagents/pandas/pandas-transform-expert.md
- subagents/code-review/data-science-reviewer.md]

---

Tengo este código que procesa un DataFrame de ~1 millón de filas:

[Pegar código]

Problemas:
1. Muy lento (tarda más de 10 minutos)
2. Usa mucha memoria (>8GB)
3. A veces da SettingWithCopyWarning

Por favor:
1. Revisa el código e identifica problemas
2. Proporciona versión optimizada
3. Incluye logging apropiado en español
4. Asegura que maneje archivos grandes eficientemente
```

### Resultado Esperado
- Análisis de problemas
- Código optimizado con operaciones vectorizadas
- Reducción significativa de tiempo y memoria
- Logging apropiado

---

## Ejemplo 3: Añadir Tests a un Pipeline

### Escenario
Tienes un DAG de Airflow sin tests y necesitas añadirlos antes de ir a producción.

### Subagentes a Usar
- Data Pipeline Tester
- Airflow DAG Expert

### DAG Existente (simplificado)
```python
@dag(dag_id='procesar_ventas', schedule='@daily')
def dag_ventas():
    @task
    def extraer():
        # Lógica de extracción
        pass

    @task
    def transformar(datos):
        # Lógica de transformación
        pass

    datos = extraer()
    transformar(datos)
```

### Prompt para Claude Code

```markdown
[Copiar contenido de:
- subagents/testing/data-pipeline-tester.md
- subagents/airflow/airflow-dag-expert.md]

---

Tengo este DAG de Airflow:

[Pegar código completo del DAG]

Necesito tests que cubran:
1. El DAG carga sin errores
2. Las dependencias entre tasks son correctas
3. Cada task funciona correctamente con datos de prueba
4. El DAG maneja errores apropiadamente
5. Tests con mocking de S3

Por favor genera:
- Tests unitarios para cada task
- Tests de integración del DAG completo
- Fixtures reutilizables
- Mocking de servicios AWS
```

### Resultado Esperado
- Suite completa de tests con pytest
- Fixtures para datos de prueba
- Mocks de servicios AWS
- Tests de casos edge y errores

---

## Ejemplo 4: Configurar Logging Completo

### Escenario
Nueva aplicación que necesita logging configurado para desarrollo, staging y producción.

### Subagentes a Usar
- Loguru Logger Expert

### Prompt para Claude Code

```markdown
[Copiar contenido de:
- subagents/logging/loguru-logger-expert.md]

---

Necesito configurar logging para mi aplicación de data science con:

1. Diferentes configuraciones por ambiente:
   - Desarrollo: DEBUG a consola y archivo
   - Staging: INFO a archivo y CloudWatch
   - Producción: WARNING+ a archivo y CloudWatch

2. Características:
   - Rotación por tamaño (500MB) y tiempo (7 días)
   - Compresión de logs antiguos
   - Formato JSON para producción
   - Logging estructurado con contexto (request_id)
   - Filtros para evitar PII
   - Decorator para logging automático de funciones

3. Todos los mensajes en español

Por favor proporciona:
- Configuración completa de loguru
- Decoradores útiles
- Ejemplos de uso en diferentes escenarios
```

### Resultado Esperado
- Configuración completa de loguru
- Soporte multi-ambiente
- Decoradores y utilidades
- Ejemplos de integración

---

## Ejemplo 5: Revisar PR antes de Merge

### Escenario
Tienes un PR con cambios en un pipeline de datos y quieres revisarlo antes de aprobar.

### Subagentes a Usar
- Data Science Code Reviewer

### Prompt para Claude Code

```markdown
[Copiar contenido de:
- subagents/code-review/data-science-reviewer.md]

---

Por favor revisa este código antes de hacer merge:

[Pegar archivos del PR]

Enfócate en:
1. Seguridad (credenciales, SQL injection, etc.)
2. Performance (optimización de Pandas, uso de memoria)
3. Manejo de errores
4. Logging apropiado en español
5. Validación de datos
6. Best practices de Airflow

Proporciona:
- Issues críticos que deben corregirse
- Sugerencias de mejora con ejemplos
- Aspectos positivos del código
```

### Resultado Esperado
- Reporte detallado de revisión
- Issues priorizados por severidad
- Código de ejemplo para correcciones
- Feedback constructivo

---

## Ejemplo 6: Migrar de Airflow v2 a v3

### Escenario
Tienes DAGs en Airflow v2 y necesitas migrarlos a v3 usando TaskFlow API.

### Subagentes a Usar
- Airflow DAG Expert

### DAG v2 (ejemplo)
```python
from airflow import DAG
from airflow.operators.python import PythonOperator

def extraer_datos():
    return datos

def transformar_datos(**context):
    ti = context['ti']
    datos = ti.xcom_pull(task_ids='extraer')
    return datos_transformados

with DAG('mi_dag', schedule_interval='@daily') as dag:
    t1 = PythonOperator(task_id='extraer', python_callable=extraer_datos)
    t2 = PythonOperator(task_id='transformar', python_callable=transformar_datos)
    t1 >> t2
```

### Prompt para Claude Code

```markdown
[Copiar contenido de:
- subagents/airflow/airflow-dag-expert.md]

---

Necesito migrar este DAG de Airflow v2 a v3:

[Pegar código v2]

Por favor:
1. Convierte a TaskFlow API (@task decorator)
2. Mejora el manejo de errores y retries
3. Añade validación con Pydantic
4. Incluye logging en español con loguru
5. Optimiza configuración de DAG
6. Añade documentación

Mantén la misma funcionalidad pero con best practices de v3.
```

### Resultado Esperado
- DAG migrado a TaskFlow API
- Mejoras en configuración y manejo de errores
- Código más limpio y mantenible

---

## Ejemplo 7: Crear Pipeline de ML

### Escenario
Pipeline para entrenar modelo de ML que lee datos de S3, preprocesa, entrena, y guarda modelo.

### Subagentes a Usar
- Airflow DAG Expert
- AWS Integration Expert
- Pandas Transform Expert
- Pydantic Schema Expert

### Prompt para Claude Code

```markdown
[Copiar contenido de todos los subagentes relevantes]

---

Necesito crear un pipeline de ML con Airflow que:

1. Descargue datos de S3 (formato Parquet)
2. Valide schema con Pydantic:
   - features: 20 columnas numéricas
   - target: columna categórica
3. Preprocese datos con Pandas:
   - Manejo de outliers
   - Normalización
   - Feature engineering
4. Entrene modelo (sklearn RandomForest)
5. Evalúe modelo (métricas: accuracy, precision, recall)
6. Si accuracy > 0.85, guarde modelo en S3
7. Loguee todas las métricas

Incluye:
- Configuración robusta de Airflow
- Manejo de grandes datasets
- Logging detallado en español
- Validación de datos
```

### Resultado Esperado
- DAG completo de pipeline ML
- Validación de datos robusta
- Logging de métricas
- Código optimizado y mantenible

---

## Tips Generales

### 1. Combinar Múltiples Subagentes
Para tareas complejas, siempre combina los subagentes relevantes. Ejemplo:
- DAG de Airflow → Airflow Expert + AWS Expert + Logger Expert

### 2. Ser Específico
Mientras más específico seas con tu prompt, mejor será el resultado:
- ❌ "Crea un DAG"
- ✅ "Crea un DAG que se ejecute cada hora, lea de S3, valide con Pydantic, y cargue a Redshift con logging en español"

### 3. Incluir Contexto
Proporciona contexto sobre tu proyecto:
- Volumetría de datos
- Restricciones de memoria/tiempo
- Ambiente (desarrollo/producción)
- Convenciones del equipo

### 4. Iterar
No dudes en pedir refinamientos:
- "Optimiza esto para usar menos memoria"
- "Añade más logging a las partes críticas"
- "Incluye más tests de casos edge"

### 5. Personalizar
Adapta los subagentes a tus necesidades:
```markdown
# Mi Experto Personalizado

Eres un experto en data science que combina:
[Incluir secciones relevantes de subagentes]

Contexto de mi proyecto:
- Dataset: 10M+ registros
- Stack: Airflow 3 + AWS + Python 3.11
- Equipo: habla español
- Convenciones: [tus convenciones]
```

---

## Recursos Adicionales

- Revisa los archivos individuales de cada subagente para más detalles
- Consulta la documentación oficial de cada herramienta
- Adapta los ejemplos a tus necesidades específicas
