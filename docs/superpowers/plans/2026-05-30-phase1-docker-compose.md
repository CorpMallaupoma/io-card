# Phase 1 — Docker Compose (Kafka + DynamoDB Local) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Levantar la infraestructura local completa con Kafka (3 topics), ZooKeeper y DynamoDB Local lista para recibir las apps NestJS en fases posteriores.

**Architecture:** Docker Compose orquesta 5 contenedores: zookeeper + kafka + kafka-init (crea topics) + dynamodb-local + dynamodb-init (crea tabla). Los contenedores init son one-shot (restart: "no") y dependen de health checks para ejecutarse solo cuando el servicio base está listo.

**Tech Stack:** Docker Compose v3.8 · Bitnami Kafka 3.5 · Bitnami ZooKeeper 3.8 · amazon/dynamodb-local · amazon/aws-cli

---

## Mapa de archivos

| Archivo | Acción | Responsabilidad |
|---------|--------|-----------------|
| `.gitignore` | Crear | Excluye node_modules, .env, dist, .superpowers |
| `.env.example` | Crear | Template de variables de entorno |
| `.env` | Crear (no commit) | Variables reales para desarrollo local |
| `docker-compose.yml` | Crear | Orquestación completa: kafka + dynamo + inits |

---

## Task 1: Inicializar repositorio git y estructura base

**Files:**
- Create: `D:\CELUPLAZA\PROYECTO IO YAPE\.gitignore`
- Create: `D:\CELUPLAZA\PROYECTO IO YAPE\.env.example`
- Create: `D:\CELUPLAZA\PROYECTO IO YAPE\.env`

- [ ] **Step 1: Inicializar git en el directorio del proyecto**

```powershell
# Navegar al directorio del proyecto y crear el repositorio git
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git init                          # Inicializa el repositorio git local
git branch -M main                # Renombra la rama por defecto a "main"
```

Expected: `Initialized empty Git repository in D:/CELUPLAZA/PROYECTO IO YAPE/.git/`

- [ ] **Step 2: Crear `.gitignore`**

Crear el archivo `D:\CELUPLAZA\PROYECTO IO YAPE\.gitignore` con este contenido:

```gitignore
# Dependencias Node
node_modules/
dist/

# Variables de entorno sensibles (nunca al repo)
.env

# Build artifacts NestJS
*.tsbuildinfo

# AWS CDK
infra/cdk.out/

# Visual companion brainstorm
.superpowers/

# Logs
*.log
logs/

# OS
.DS_Store
Thumbs.db

# Docker volumes locales
.docker-data/
```

- [ ] **Step 3: Crear `.env.example`**

Crear `D:\CELUPLAZA\PROYECTO IO YAPE\.env.example`:

```env
# ── Kafka ──────────────────────────────────────────────────────────
KAFKA_BROKER=localhost:9093          # Listener externo para apps locales (fuera de Docker)
KAFKA_GROUP_ID=io-card-processor-group  # Consumer group del card-processor

# ── DynamoDB Local ─────────────────────────────────────────────────
DYNAMO_ENDPOINT=http://localhost:8000   # Endpoint DynamoDB local (dentro de Docker: http://dynamodb-local:8000)
DYNAMO_REGION=us-east-1                 # Región simulada (cualquier valor válido)
DYNAMO_ACCESS_KEY_ID=local              # Credencial fake para DynamoDB Local
DYNAMO_SECRET_ACCESS_KEY=local          # Credencial fake para DynamoDB Local
DYNAMO_TABLE_NAME=io-cards              # Nombre de la tabla principal

# ── card-issuer ────────────────────────────────────────────────────
PORT=3001                               # Puerto HTTP del API REST

# ── card-processor ─────────────────────────────────────────────────
# (sin puerto, es un consumer puro)
```

- [ ] **Step 4: Crear `.env` (copia de .env.example para uso inmediato)**

```powershell
# Copia el template como archivo .env real para desarrollo local
Copy-Item ".env.example" ".env"
```

- [ ] **Step 5: Primer commit**

```powershell
git add .gitignore .env.example       # Agrega solo los archivos seguros al staging
git commit -m "chore: init repo with gitignore and env template"
```

---

## Task 2: docker-compose.yml — ZooKeeper + Kafka con healthchecks

**Files:**
- Create: `D:\CELUPLAZA\PROYECTO IO YAPE\docker-compose.yml`

- [ ] **Step 1: Crear docker-compose.yml con ZooKeeper y Kafka**

Crear `D:\CELUPLAZA\PROYECTO IO YAPE\docker-compose.yml`:

```yaml
version: '3.8'

services:

  # ── ZooKeeper: coordinador de clúster para Kafka ──────────────────
  zookeeper:
    image: bitnami/zookeeper:3.8
    container_name: io-zookeeper
    ports:
      - "2181:2181"                    # Puerto estándar ZooKeeper
    environment:
      - ALLOW_ANONYMOUS_LOGIN=yes      # Sin autenticación para entorno local
    healthcheck:
      test: ["CMD-SHELL", "echo ruok | nc localhost 2181 | grep imok"]
      interval: 10s                    # Chequea cada 10 segundos
      timeout: 5s                      # Timeout de cada chequeo
      retries: 5                       # Máximo 5 reintentos antes de marcar unhealthy
    networks:
      - io-network

  # ── Kafka: broker de mensajes principal ───────────────────────────
  kafka:
    image: bitnami/kafka:3.5
    container_name: io-kafka
    ports:
      - "9092:9092"                    # Listener interno (entre containers)
      - "9093:9093"                    # Listener externo (apps NestJS en host)
    depends_on:
      zookeeper:
        condition: service_healthy     # Solo arranca cuando ZooKeeper esté listo
    environment:
      - KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,EXTERNAL://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092,EXTERNAL://localhost:9093
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
      - KAFKA_CFG_INTER_BROKER_LISTENER_NAME=PLAINTEXT
      - ALLOW_PLAINTEXT_LISTENER=yes
      - KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=false  # Topics creados explícitamente (mejor control)
      - KAFKA_CFG_LOG_RETENTION_HOURS=24           # Retención de mensajes: 24h para local
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 15s
      timeout: 10s
      retries: 5
      start_period: 30s               # Espera 30s antes del primer chequeo (Kafka tarda en arrancar)
    networks:
      - io-network

networks:
  io-network:
    name: io-network                  # Red compartida por todos los servicios
    driver: bridge
```

- [ ] **Step 2: Levantar solo ZooKeeper y Kafka para verificar**

```powershell
# Levanta solo los servicios de Kafka (sin init ni dynamo aún)
docker compose up zookeeper kafka -d

# Muestra el estado y health de los containers en tiempo real
docker compose ps
```

Expected: ambos containers en estado `healthy` tras ~45 segundos.

- [ ] **Step 3: Verificar que Kafka responde**

```powershell
# Lista los topics de Kafka (debe estar vacío, pero responder sin error)
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected: output vacío sin errores.

- [ ] **Step 4: Bajar los servicios temporalmente**

```powershell
# Detiene y elimina los containers (los volúmenes se conservan)
docker compose down
```

- [ ] **Step 5: Commit**

```powershell
git add docker-compose.yml
git commit -m "feat(infra): add zookeeper and kafka services to docker-compose"
```

---

## Task 3: kafka-init — Crear los 3 topics

**Files:**
- Modify: `D:\CELUPLAZA\PROYECTO IO YAPE\docker-compose.yml` (agregar servicio kafka-init)

- [ ] **Step 1: Agregar el servicio kafka-init al docker-compose.yml**

Agregar dentro de `services:`, después del servicio `kafka:`, antes del bloque `networks:`:

```yaml
  # ── kafka-init: crea los 3 topics al arrancar (one-shot) ──────────
  kafka-init:
    image: bitnami/kafka:3.5
    container_name: io-kafka-init
    depends_on:
      kafka:
        condition: service_healthy    # Solo ejecuta cuando Kafka esté healthy
    command:
      - bash
      - -c
      - |
        echo ">>> Creando topics en Kafka..."

        # Topic principal: solicitudes de tarjeta (particiones=3 para paralelismo)
        kafka-topics.sh --bootstrap-server kafka:9092 \
          --create --if-not-exists \
          --topic io.card.requested.v1 \
          --partitions 3 \
          --replication-factor 1

        # Topic de éxito: tarjetas emitidas
        kafka-topics.sh --bootstrap-server kafka:9092 \
          --create --if-not-exists \
          --topic io.cards.issued.v1 \
          --partitions 3 \
          --replication-factor 1

        # Topic DLQ: mensajes fallidos tras máximo reintentos (1 partición basta)
        kafka-topics.sh --bootstrap-server kafka:9092 \
          --create --if-not-exists \
          --topic io.card.requested.v1.dlq \
          --partitions 1 \
          --replication-factor 1

        echo ">>> Topics creados exitosamente:"
        kafka-topics.sh --bootstrap-server kafka:9092 --list
    restart: "no"                     # No reiniciar: es un job de inicialización
    networks:
      - io-network
```

- [ ] **Step 2: Levantar kafka + init y verificar los topics**

```powershell
# Levanta ZooKeeper, Kafka y el init de topics
docker compose up zookeeper kafka kafka-init -d

# Sigue los logs del container init para ver si los topics se crearon
docker compose logs kafka-init
```

Expected en los logs:
```
>>> Creando topics en Kafka...
>>> Topics creados exitosamente:
io.card.requested.v1
io.card.requested.v1.dlq
io.cards.issued.v1
```

- [ ] **Step 3: Verificar los 3 topics desde Kafka directamente**

```powershell
# Lista todos los topics existentes en el broker Kafka
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected:
```
io.card.requested.v1
io.card.requested.v1.dlq
io.cards.issued.v1
```

- [ ] **Step 4: Verificar detalle de un topic (particiones y replication)**

```powershell
# Muestra la configuración detallada del topic principal
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic io.card.requested.v1
```

Expected: `PartitionCount: 3`, `ReplicationFactor: 1`

- [ ] **Step 5: Bajar servicios**

```powershell
docker compose down
```

- [ ] **Step 6: Commit**

```powershell
git add docker-compose.yml
git commit -m "feat(infra): add kafka-init service to create topics on startup"
```

---

## Task 4: DynamoDB Local + dynamodb-init (tabla io-cards con TTL)

**Files:**
- Modify: `D:\CELUPLAZA\PROYECTO IO YAPE\docker-compose.yml` (agregar dynamodb-local + dynamodb-init)

- [ ] **Step 1: Agregar dynamodb-local y dynamodb-init al docker-compose.yml**

Agregar dentro de `services:`, después de `kafka-init:`, antes de `networks:`:

```yaml
  # ── DynamoDB Local: base de datos local compatible con AWS DynamoDB ──
  dynamodb-local:
    image: amazon/dynamodb-local:latest
    container_name: io-dynamodb-local
    ports:
      - "8000:8000"                   # Puerto estándar DynamoDB (igual que AWS SDK espera por defecto)
    command:
      - "-jar"
      - "DynamoDBLocal.jar"
      - "-sharedDb"                   # Comparte la DB entre todas las conexiones (útil para local)
      - "-inMemory"                   # En memoria: más rápido, se resetea al reiniciar el container
    healthcheck:
      # DynamoDB Local responde HTTP 400 al GET / (body de error válido = servicio UP)
      # curl sale con 0 si logra conectar, sin importar el código HTTP
      test: ["CMD-SHELL", "curl -s http://localhost:8000 -o /dev/null && exit 0 || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - io-network

  # ── dynamodb-init: crea la tabla io-cards y configura TTL (one-shot) ──
  dynamodb-init:
    image: amazon/aws-cli:latest
    container_name: io-dynamodb-init
    depends_on:
      dynamodb-local:
        condition: service_healthy    # Solo ejecuta cuando DynamoDB Local esté listo
    environment:
      - AWS_ACCESS_KEY_ID=local          # Credencial fake requerida por el CLI (valor libre)
      - AWS_SECRET_ACCESS_KEY=local      # Credencial fake requerida por el CLI (valor libre)
      - AWS_DEFAULT_REGION=us-east-1     # Región simulada (cualquier región AWS válida)
    entrypoint:
      - bash
      - -c
      - |
        echo ">>> Creando tabla io-cards en DynamoDB Local..."

        # Crea la tabla con PK = CUSTOMER#<DNI>, modo on-demand (sin provisioned capacity)
        aws dynamodb create-table \
          --endpoint-url http://dynamodb-local:8000 \
          --table-name io-cards \
          --attribute-definitions AttributeName=PK,AttributeType=S \
          --key-schema AttributeName=PK,KeyType=HASH \
          --billing-mode PAY_PER_REQUEST

        echo ">>> Configurando TTL en atributo nextEvaluationDate..."

        # Habilita TTL: DynamoDB eliminará items cuando nextEvaluationDate (Unix timestamp) expire
        aws dynamodb update-time-to-live \
          --endpoint-url http://dynamodb-local:8000 \
          --table-name io-cards \
          --time-to-live-specification Enabled=true,AttributeName=nextEvaluationDate

        echo ">>> Verificando tabla creada:"
        aws dynamodb describe-table \
          --endpoint-url http://dynamodb-local:8000 \
          --table-name io-cards \
          --query 'Table.{Status:TableStatus,TTL:TimeToLiveDescription}' \
          --output table

        echo ">>> DynamoDB Local lista."
    restart: "no"                     # Job de inicialización: no reiniciar
    networks:
      - io-network
```

- [ ] **Step 2: Levantar el stack completo**

```powershell
# Levanta todos los servicios definidos en docker-compose.yml
docker compose up -d

# Muestra el estado de todos los containers
docker compose ps
```

Expected: todos los containers `healthy` o `exited (0)` para los init.

- [ ] **Step 3: Verificar logs de dynamodb-init**

```powershell
# Muestra los logs del container de inicialización de DynamoDB
docker compose logs dynamodb-init
```

Expected:
```
>>> Creando tabla io-cards en DynamoDB Local...
>>> Configurando TTL en atributo nextEvaluationDate...
>>> Verificando tabla creada:
...TableStatus: ACTIVE...
>>> DynamoDB Local lista.
```

- [ ] **Step 4: Verificar la tabla desde fuera de Docker**

```powershell
# Lista todas las tablas en DynamoDB Local desde el host (requiere AWS CLI instalado)
aws dynamodb list-tables `
  --endpoint-url http://localhost:8000 `
  --region us-east-1 `
  --no-cli-pager     # Evita paginación interactiva
```

Expected: `{ "TableNames": ["io-cards"] }`

> Si no tienes AWS CLI instalado en el host, usa el Step alternativo:

```powershell
# Alternativa: ejecuta el comando dentro del container init
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local `
  -e AWS_SECRET_ACCESS_KEY=local `
  -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb list-tables `
  --endpoint-url http://dynamodb-local:8000   # Usa el hostname interno del container
```

- [ ] **Step 5: Insertar un item de prueba y leerlo**

```powershell
# Inserta un item de prueba para verificar lectura/escritura en la tabla
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local `
  -e AWS_SECRET_ACCESS_KEY=local `
  -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb put-item `
  --endpoint-url http://dynamodb-local:8000 `
  --table-name io-cards `
  --item '{"PK":{"S":"CUSTOMER#99999999"},"status":{"S":"PENDING"},"requestId":{"S":"test-uuid-001"},"hasCard":{"BOOL":false},"isEvaluated":{"BOOL":false}}'

# Lee el item recién insertado para confirmar persistencia
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local `
  -e AWS_SECRET_ACCESS_KEY=local `
  -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb get-item `
  --endpoint-url http://dynamodb-local:8000 `
  --table-name io-cards `
  --key '{"PK":{"S":"CUSTOMER#99999999"}}'   # Busca por PK exacto
```

Expected: el item completo con todos los campos.

- [ ] **Step 6: Eliminar el item de prueba**

```powershell
# Elimina el item de prueba para dejar la tabla limpia
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local `
  -e AWS_SECRET_ACCESS_KEY=local `
  -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb delete-item `
  --endpoint-url http://dynamodb-local:8000 `
  --table-name io-cards `
  --key '{"PK":{"S":"CUSTOMER#99999999"}}'
```

- [ ] **Step 7: Commit**

```powershell
git add docker-compose.yml
git commit -m "feat(infra): add dynamodb-local and auto-create io-cards table with TTL"
```

---

## Task 5: Verificación end-to-end y smoke test del stack completo

**Files:**
- No new files — verificación del estado final

- [ ] **Step 1: Reiniciar el stack desde cero (simula primer arranque)**

```powershell
# Para y elimina containers + volúmenes para simular arranque limpio
docker compose down -v

# Levanta todo de nuevo desde cero
docker compose up -d

# Muestra los logs de todos los containers en tiempo real (Ctrl+C para salir)
docker compose logs -f
```

- [ ] **Step 2: Esperar a que todos los inits terminen y verificar estado**

```powershell
# Muestra el estado actual de todos los containers con su health
docker compose ps

# Muestra solo los containers que no estén healthy o exited(0)
docker compose ps --filter "status=restarting"   # No debe haber ninguno
```

Expected final:

| Container | Status |
|-----------|--------|
| io-zookeeper | Up (healthy) |
| io-kafka | Up (healthy) |
| io-kafka-init | Exited (0) |
| io-dynamodb-local | Up (healthy) |
| io-dynamodb-init | Exited (0) |

- [ ] **Step 3: Smoke test Kafka — producir y consumir un mensaje**

```powershell
# Terminal 1: abrir un consumer que escuche desde el inicio del topic
docker compose exec kafka kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic io.card.requested.v1 `
  --from-beginning `
  --max-messages 1             # Sale después de leer 1 mensaje
```

En otra terminal PowerShell:
```powershell
# Terminal 2: produce un mensaje de prueba al topic principal
echo '{"test":"smoke-test"}' | docker compose exec -T kafka kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic io.card.requested.v1   # Envía al topic de solicitudes
```

Expected en Terminal 1: `{"test":"smoke-test"}`

- [ ] **Step 4: Smoke test DynamoDB — verificar tabla desde el host**

```powershell
# Describe la tabla para confirmar configuración (TTL, billing mode, status)
aws dynamodb describe-table `
  --endpoint-url http://localhost:8000 `
  --region us-east-1 `
  --table-name io-cards `
  --query 'Table.{Status:TableStatus,BillingMode:BillingModeSummary.BillingMode,TTL:TimeToLiveDescription.TimeToLiveStatus}' `
  --output table `
  --no-cli-pager
```

Expected:
```
---------------------------------
| Status  | ACTIVE               |
| Billing | PAY_PER_REQUEST      |
| TTL     | ENABLED              |
---------------------------------
```

- [ ] **Step 5: Commit final de la fase**

```powershell
git add .
git commit -m "feat(infra): phase 1 complete - kafka + dynamodb-local fully operational"
```

---

## Resumen de la Fase 1

Al completar esta fase tendrás:

| Servicio | URL local | Estado |
|----------|-----------|--------|
| Kafka broker (externo) | `localhost:9093` | ✅ Listo para apps NestJS |
| Kafka broker (interno) | `kafka:9092` | ✅ Listo para containers |
| Kafka topics | 3 topics creados | ✅ `requested`, `issued`, `dlq` |
| DynamoDB Local | `http://localhost:8000` | ✅ Tabla `io-cards` con TTL |

**Siguiente fase:** Fase 2 — Scaffold del monorepo NestJS (`nest new io-card-solution --monorepo`) y configuración del `libs/shared`.
