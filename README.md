# Subagentes Especializados para Data Science con Claude Code

Colección de subagentes especializados para Claude Code enfocados en data science, data engineering, y desarrollo con AWS, Airflow v3, Python, Pandas, Pydantic y loguru.

## 🎯 Descripción

Este repositorio contiene un conjunto de **prompts especializados** (subagentes) diseñados para ayudar a data scientists y data engineers a programar de manera más eficiente con Claude Code. Cada subagente es un experto en un área específica del stack tecnológico común en proyectos de datos.

## 📋 Subagentes Disponibles

### 1. 🔄 Airflow DAG Expert
**Archivo**: `subagents/airflow/airflow-dag-expert.md`

Especialista en crear y optimizar DAGs de Apache Airflow v3.

**Capacidades**:
- Crear DAGs usando TaskFlow API
- Optimizar pipelines de datos
- Configurar sensores y triggers
- Integración con AWS (S3, EMR, Glue, Redshift)
- Manejo robusto de errores y retries
- Logging en español con loguru

**Cuándo usar**:
- Crear nuevos DAGs de Airflow
- Optimizar DAGs existentes
- Resolver problemas de dependencias entre tasks
- Configurar integraciones con AWS

### 2. ✅ Pydantic Schema Expert
**Archivo**: `subagents/pydantic/pydantic-schema-expert.md`

Especialista en validación de datos con Pydantic v2.

**Capacidades**:
- Crear modelos Pydantic robustos
- Implementar validadores personalizados
- Validar DataFrames de Pandas
- Crear schemas para configuraciones
- Integración con Airflow y APIs
- Mensajes de error en español

**Cuándo usar**:
- Validar datos de entrada/salida
- Crear configuraciones type-safe
- Validar schemas de DataFrames
- Crear modelos de datos para APIs

### 3. 🐼 Pandas Transform Expert
**Archivo**: `subagents/pandas/pandas-transform-expert.md`

Especialista en transformaciones de datos con Pandas.

**Capacidades**:
- Transformaciones eficientes y optimizadas
- Limpieza y preparación de datos
- Agregaciones complejas
- Optimización de memoria y rendimiento
- Manejo de grandes volúmenes
- Logging detallado de transformaciones

**Cuándo usar**:
- Transformar y limpiar datasets
- Realizar agregaciones complejas
- Optimizar uso de memoria
- Detectar y manejar outliers
- Trabajar con series temporales

### 4. ☁️ AWS Integration Expert
**Archivo**: `subagents/aws/aws-integration-expert.md`

Especialista en integraciones con servicios de AWS.

**Capacidades**:
- S3: lectura/escritura de archivos (CSV, Parquet, JSON)
- Secrets Manager: gestión segura de credenciales
- Athena: queries SQL sobre datos en S3
- SQS/SNS: mensajería y notificaciones
- CloudWatch: logging y monitoreo
- Retries con exponential backoff
- Manejo robusto de errores

**Cuándo usar**:
- Leer/escribir archivos en S3
- Ejecutar queries en Athena
- Gestionar credenciales de forma segura
- Implementar pipelines con servicios AWS
- Configurar logging a CloudWatch

### 5. 📝 Loguru Logger Expert
**Archivo**: `subagents/logging/loguru-logger-expert.md`

Especialista en logging con loguru en español.

**Capacidades**:
- Configuración de loguru para diferentes ambientes
- Logging estructurado con contexto
- Rotación y retención automática
- Integración con Airflow y AWS CloudWatch
- Decoradores para logging automático
- Filtros personalizados
- Logging de métricas y performance

**Cuándo usar**:
- Configurar logging para una aplicación
- Implementar logging en DAGs de Airflow
- Enviar logs a CloudWatch
- Loguear métricas de performance
- Crear filtros de logging personalizados

### 6. 🔍 Data Science Code Reviewer
**Archivo**: `subagents/code-review/data-science-reviewer.md`

Especialista en revisión de código para proyectos de data science.

**Capacidades**:
- Identificar problemas de seguridad
- Detectar issues de rendimiento
- Verificar mejores prácticas
- Revisar código de Airflow, Pandas, Pydantic
- Validar manejo de errores
- Feedback constructivo y educativo
- Sugerencias con ejemplos de código

**Cuándo usar**:
- Revisar código antes de hacer PR
- Identificar problemas de seguridad
- Optimizar rendimiento
- Validar que se siguen best practices
- Revisar DAGs de Airflow

### 7. 🧪 Data Pipeline Tester
**Archivo**: `subagents/testing/data-pipeline-tester.md`

Especialista en testing de pipelines de datos.

**Capacidades**:
- Tests unitarios con pytest
- Tests de DAGs de Airflow
- Mocking de servicios AWS
- Tests de transformaciones Pandas
- Property-based testing con Hypothesis
- Tests de calidad de datos
- Tests de performance
- Fixtures reutilizables

**Cuándo usar**:
- Escribir tests para pipelines
- Testear DAGs de Airflow
- Mockear servicios AWS
- Validar calidad de datos
- Tests de performance y escalabilidad

## 🚀 Cómo Usar

### Opción 1: Uso Directo con Claude Code

1. **Abre Claude Code** en tu proyecto
2. **Copia el contenido** del subagente que necesitas
3. **Pega en el chat** con tu pregunta específica

Ejemplo:
```
[Pegar contenido de airflow-dag-expert.md]

Necesito crear un DAG que:
- Lea datos de S3 cada día a las 2 AM
- Transforme los datos con Pandas
- Valide con Pydantic
- Cargue a Redshift
- Incluya logging en español
```

### Opción 2: Como Referencia

Mantén los archivos abiertos en tu editor como referencia mientras programas:

- **Templates**: Copia y adapta los templates de código
- **Patrones**: Implementa los patrones comunes
- **Mejores prácticas**: Verifica que sigues las guías

### Opción 3: Configuración Personalizada

Puedes crear tu propia versión personalizada combinando múltiples subagentes:

```markdown
# Mi Experto Personalizado

Eres un experto que combina:
- [Incluir sección de airflow-dag-expert.md]
- [Incluir sección de pydantic-schema-expert.md]
- [Incluir sección de loguru-logger-expert.md]

Especializado en mi proyecto que usa: [descripción]
```

## 📁 Estructura del Repositorio

```
claude-subagent/
├── README.md                          # Este archivo
├── GUIA_USO.md                       # Guía detallada de uso
├── subagents/
│   ├── airflow/
│   │   └── airflow-dag-expert.md     # Experto en Airflow DAGs
│   ├── pydantic/
│   │   └── pydantic-schema-expert.md # Experto en Pydantic
│   ├── pandas/
│   │   └── pandas-transform-expert.md # Experto en Pandas
│   ├── aws/
│   │   └── aws-integration-expert.md # Experto en AWS
│   ├── logging/
│   │   └── loguru-logger-expert.md   # Experto en Loguru
│   ├── code-review/
│   │   └── data-science-reviewer.md  # Revisor de código
│   └── testing/
│       └── data-pipeline-tester.md   # Experto en testing
└── examples/
    └── ejemplo_uso.md                # Ejemplos de uso

```

## 💡 Ejemplos de Uso

### Ejemplo 1: Crear un DAG Completo

```
Usando: Airflow DAG Expert + Pydantic Schema Expert + Loguru Logger Expert

Prompt: "Necesito crear un DAG que procese archivos CSV de S3, valide los datos
con Pydantic, transforme con Pandas, y cargue a Redshift. Incluye logging
completo en español."
```

### Ejemplo 2: Optimizar Código Existente

```
Usando: Pandas Transform Expert + Data Science Code Reviewer

Prompt: "Tengo este código de Pandas [pegar código]. ¿Cómo puedo optimizarlo
para que use menos memoria y sea más rápido?"
```

### Ejemplo 3: Revisar y Testear

```
Usando: Data Science Code Reviewer + Data Pipeline Tester

Prompt: "Revisa este DAG [pegar código] y genera tests apropiados incluyendo
mocking de S3."
```

## 🛠️ Stack Tecnológico Soportado

- **Python**: 3.9+
- **Airflow**: v3.x
- **Pandas**: Latest
- **Pydantic**: v2.x
- **AWS SDK (boto3)**: Latest
- **Loguru**: Latest
- **Pytest**: Para testing

## 📚 Recursos Adicionales

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Pydantic Documentation](https://docs.pydantic.dev/)
- [Pandas Documentation](https://pandas.pydata.org/docs/)
- [AWS SDK for Python](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html)
- [Loguru Documentation](https://loguru.readthedocs.io/)

## 🤝 Contribuir

Si quieres añadir más subagentes o mejorar los existentes:

1. Fork el repositorio
2. Crea una rama con tu feature
3. Haz commit de tus cambios
4. Crea un Pull Request

## 📄 Licencia

Este proyecto está bajo la licencia MIT. Ver archivo `LICENSE` para más detalles.

## ✨ Características Especiales

### ✅ Todos los mensajes en español
Todos los subagentes generan código con logs, comentarios y mensajes en español.

### ✅ Enfocados en data science
Optimizados específicamente para pipelines de datos y proyectos de data science.

### ✅ Best practices incluidas
Cada subagente incorpora las mejores prácticas de la industria.

### ✅ Templates listos para usar
Código de ejemplo que puedes copiar y adaptar directamente.

### ✅ Integración completa
Los subagentes están diseñados para trabajar juntos en proyectos complejos.

## 🎓 Para Quién es Esto

Este conjunto de subagentes es ideal para:

- **Data Scientists** que trabajan con Python y AWS
- **Data Engineers** que usan Airflow para orquestar pipelines
- **Developers** en equipos de datos que necesitan ayuda con best practices
- **Equipos** que quieren estandarizar su código de datos

## 🚦 Próximos Pasos

1. **Explora** los subagentes en la carpeta `subagents/`
2. **Lee** los ejemplos de uso completos
3. **Prueba** con tus propios proyectos
4. **Personaliza** según tus necesidades específicas
5. **Comparte** mejoras con la comunidad

---

**¿Preguntas o sugerencias?** Abre un issue en el repositorio.

**¿Te resultó útil?** Dale una ⭐ al repositorio.
