# IO Card Issuance System

Sistema de emisión de tarjetas bancarias para nuevos clientes de IO Neobanco, basado en arquitectura event-driven con Kafka y NestJS.

**Regla de negocio clave:** cada cliente puede tener como máximo una tarjeta activa.

---

## Arquitectura

```
Cliente HTTP
    │
    ▼ POST /cards/issue
┌─────────────────────────────┐
│  card-issuer  (NestJS HTTP) │  ── publica ──▶  Kafka: io.card.requested.v1
│  Puerto 3001                │
└─────────────────────────────┘
                                           │
                                           ▼ consume
                               ┌─────────────────────────────┐
                               │  card-processor  (Consumer)  │
                               │  Motor de reglas simulado    │
                               │  Retry: 1s → 2s → 4s        │
                               └─────────────────────────────┘
                                        │              │
                               Éxito    │              │  Fallo tras 3 reintentos
                                        ▼              ▼
                               io.cards.issued.v1   io.card.requested.v1.dlq
                                        │
                                        ▼
                               DynamoDB: status=APPROVED, cardDetails
```

### Stack tecnológico

| Capa | Tecnología |
|------|-----------|
| Framework | NestJS 11 + TypeScript 5 |
| Mensajería | Apache Kafka (KRaft mode) via KafkaJS |
| Base de datos | Amazon DynamoDB (Local para dev, AWS para prod) |
| Logger | nestjs-pino (JSON estructurado) |
| IaC | AWS CDK (en `infra/`) |
| Contenedores | Docker Compose |

---

## Estructura del proyecto

```
io-card-solution/
├── apps/
│   ├── card-issuer/       # API REST — POST /cards/issue
│   └── card-processor/    # Consumer Kafka — lógica de emisión
├── libs/
│   └── shared/            # Contratos compartidos: DTOs, eventos, entidades
├── infra/                 # AWS CDK (Phase 6)
├── docker-compose.yml     # Kafka + DynamoDB Local
├── nest-cli.json          # Configuración monorepo NestJS
├── package.json
└── tsconfig.json
```

---

## Prerrequisitos

| Herramienta | Versión mínima | Notas |
|-------------|---------------|-------|
| Node.js | 20.x | `node --version` |
| npm | 10.x | incluido con Node |
| Docker Desktop | 4.x | con Docker Compose v2 |
| AWS CLI | 2.x | opcional, para verificar DynamoDB local |

---

## Ejecución — Inicio rápido

### 1. Clonar e instalar dependencias

```bash
git clone <repo-url>
cd io-card-solution

# Instala todas las dependencias del monorepo
npm install

# Copia las variables de entorno
cp .env.example .env
```

### 2. Levantar la infraestructura local (Kafka + DynamoDB)

```bash
# Levanta Kafka (KRaft mode), kafka-init (crea topics), DynamoDB Local y dynamodb-init (crea tabla)
docker compose up -d

# Verifica que todos los servicios estén healthy
docker compose ps
```

Servicios levantados:

| Servicio | URL local | Descripción |
|---------|-----------|-------------|
| Kafka (externo) | `localhost:9094` | Listener para apps fuera de Docker |
| Kafka (interno) | `kafka:9092` | Listener entre containers |
| DynamoDB Local | `http://localhost:8000` | Emula AWS DynamoDB |

Topics Kafka creados automáticamente:

| Topic | Propósito |
|-------|-----------|
| `io.card.requested.v1` | Solicitudes de tarjeta (PENDING) |
| `io.cards.issued.v1` | Resultado de emisión (APPROVED) |
| `io.card.requested.v1.dlq` | Dead Letter Queue (fallos tras 3 reintentos) |

### 3. Arrancar los servicios NestJS

En dos terminales separadas:

**Terminal 1 — card-processor (consumer):**
```bash
npx nest start card-processor --watch
```

Espera ver:
```
[card-processor] Kafka consumer escuchando io.card.requested.v1
```

**Terminal 2 — card-issuer (API REST):**
```bash
npx nest start card-issuer --watch
```

Espera ver:
```
[card-issuer] Kafka producer conectado
[card-issuer] Nest application successfully started
```

---

## Probar el sistema

### Solicitar una tarjeta (flujo exitoso)

```bash
curl -X POST http://localhost:3001/cards/issue \
  -H "Content-Type: application/json" \
  -d '{
    "customer": {
      "documentType": "DNI",
      "documentNumber": "12345678",
      "fullName": "Juan Perez",
      "age": 25,
      "email": "juan@example.com"
    },
    "product": {
      "type": "VISA",
      "currency": "PEN"
    },
    "forceError": false
  }'
```

**Respuesta 202:**
```json
{
  "requestId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "PENDING"
}
```

### Forzar el flujo DLQ (para testing)

Usar `forceError: true` en el payload — el processor fallará los 4 intentos y publicará en el DLQ:

```bash
curl -X POST http://localhost:3001/cards/issue \
  -H "Content-Type: application/json" \
  -d '{
    "customer": {
      "documentType": "DNI",
      "documentNumber": "99999999",
      "fullName": "Test DLQ",
      "age": 30,
      "email": "dlq@example.com"
    },
    "product": { "type": "VISA", "currency": "USD" },
    "forceError": true
  }'
```

### Verificar eventos en Kafka

```bash
# Ver eventos publicados en el topic principal
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic io.card.requested.v1 \
  --from-beginning --max-messages 5 --timeout-ms 5000

# Ver tarjetas emitidas exitosamente
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic io.cards.issued.v1 \
  --from-beginning --max-messages 5 --timeout-ms 5000

# Ver mensajes en el DLQ
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic io.card.requested.v1.dlq \
  --from-beginning --max-messages 5 --timeout-ms 5000
```

### Verificar DynamoDB

> **Windows PowerShell:** tiene un bug conocido en PS5 que strip las comillas dobles en argumentos JSON a ejecutables nativos. Usar las opciones de abajo.

**Opción A — `scan` (PowerShell, sin argumentos JSON — más simple):**
```powershell
# Lista todos los registros de la tabla (funciona en PowerShell sin escaping)
aws dynamodb scan `
  --endpoint-url http://localhost:8000 `
  --region us-east-1 `
  --table-name io-cards `
  --no-cli-pager
```

**Opción B — `file://` (PowerShell, para buscar por DNI específico):**
```powershell
# Escribe el key a un archivo temporal (evita el problema de escaping)
'{"PK":{"S":"CUSTOMER#12345678"}}' | Out-File -FilePath "$env:TEMP\key.json" -Encoding utf8 -NoNewline

# Usa file:// para leer el JSON desde el archivo
aws dynamodb get-item `
  --endpoint-url http://localhost:8000 `
  --region us-east-1 `
  --table-name io-cards `
  --key "file://$env:TEMP/key.json" `
  --no-cli-pager
```

**Opción C — Git Bash (comillas simples funcionan igual que en Linux):**
```bash
aws dynamodb get-item \
  --endpoint-url http://localhost:8000 \
  --region us-east-1 \
  --table-name io-cards \
  --key '{"PK":{"S":"CUSTOMER#12345678"}}' \
  --no-cli-pager
```

---

## Errores esperados del API

| Código | Causa | Respuesta |
|--------|-------|-----------|
| `202` | Solicitud recibida | `{ requestId, status: "PENDING" }` |
| `400` | DTO inválido (DNI, email, tipo, etc.) | Detalle de validación |
| `403` | Cliente en período de cooldown | `"Aún no calificas, inténtalo en X días"` |
| `409` | Cliente ya tiene tarjeta activa | `"Ya tienes una tarjeta activa"` |

---

## Variables de entorno (`.env`)

```env
# Kafka
KAFKA_BROKER=localhost:9094           # Puerto externo del apache/kafka container
KAFKA_GROUP_ID=io-card-processor-group

# DynamoDB
DYNAMO_ENDPOINT=http://localhost:8000
DYNAMO_REGION=us-east-1
DYNAMO_ACCESS_KEY_ID=local
DYNAMO_SECRET_ACCESS_KEY=local
DYNAMO_TABLE_NAME=io-cards

# card-issuer
PORT=3001
```

> **Nota:** Para containers Docker, usar `KAFKA_BROKER=kafka:9092` y `DYNAMO_ENDPOINT=http://dynamodb-local:8000`.

---

## Ejecutar tests unitarios

```bash
# Todos los tests del monorepo
npx jest --no-coverage

# Solo card-issuer (CardsService — 5 tests)
npx jest apps/card-issuer/src/cards/cards.service.spec.ts --no-coverage --verbose

# Solo card-processor (ProcessorService — 5 tests)
npx jest apps/card-processor/src/processor/processor.service.spec.ts --no-coverage --verbose
```

---

## Diseño de la tabla DynamoDB — `io-cards`

| Atributo | Tipo | Descripción |
|----------|------|-------------|
| `PK` | String | `CUSTOMER#<DNI>` — clave única por cliente |
| `requestId` | String | UUID del flujo — trazabilidad Kafka ↔ DB |
| `status` | String | `PENDING` → `APPROVED` (en proceso de emisión) |
| `hasCard` | Boolean | `true` cuando APPROVED — bloqueo rápido en card-issuer |
| `isEvaluated` | Boolean | `true` cuando el processor terminó de evaluar |
| `lastEvaluationDate` | String | ISO 8601 — fecha de la última evaluación |
| `nextEvaluationDate` | Number | Unix timestamp (TTL DynamoDB) — `now + 30d` si REJECTED |
| `cardDetails` | Map | `{ pan, cvv, expDate }` — solo presente si APPROVED |

---

## Lógica del card-processor

```
Consume evento io.card.requested.v1
         │
         ▼
Simula carga (200-500ms delay)
         │
         ▼
Motor de reglas (70% éxito | forceError=true → siempre falla)
         │
    ┌────┴────┐
  Éxito    Fallo
    │         │
    │    Retry: 1s → 2s → 4s (máx 3 reintentos)
    │         │
    │    ¿Agotados?
    │         │ Sí
    │    DLQ: io.card.requested.v1.dlq
    │         { reason, attempts: 4, originalPayload }
    │
    ▼
DynamoDB: PutItem (status=APPROVED, hasCard=true, cardDetails)
Kafka:    io.cards.issued.v1 (CloudEvent envelope)
```

---

## Estructura de eventos (CloudEvents)

```json
{
  "id": 1,
  "source": "uuid-del-requestId",
  "type": "io.card.requested.v1",
  "data": {
    "requestId": "uuid",
    "customer": { "documentType": "DNI", "documentNumber": "12345678", ... },
    "product": { "type": "VISA", "currency": "PEN" },
    "status": "PENDING",
    "forceError": false,
    "error": {}
  }
}
```

---

## Detener el sistema

```bash
# Detiene los servicios NestJS: Ctrl+C en cada terminal

# Detiene y elimina los containers Docker (datos en memoria se pierden)
docker compose down

# Detiene conservando el estado (reiniciar DynamoDB recreará la tabla via dynamodb-init)
docker compose stop
```

---

## Fases de implementación

| Fase | Descripción | Estado |
|------|-------------|--------|
| 1 | Docker Compose: Kafka + DynamoDB Local | ✅ |
| 2 | Scaffold monorepo NestJS | ✅ |
| 3 | card-issuer: POST /cards/issue | ✅ |
| 4 | card-processor: consumer + retry + DLQ | ✅ |
| 5 | README y documentación | ✅ |
| 6 | AWS CDK: deploy en nube | 🔲 |
