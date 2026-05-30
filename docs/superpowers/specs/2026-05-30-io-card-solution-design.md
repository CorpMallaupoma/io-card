# IO Card Solution — Design Spec

**Date:** 2026-05-30  
**Project:** IO Neobanco — Card Issuance System (Tech Lead Challenge BCP/Yape)  
**Status:** Approved

---

## 1. Contexto y Objetivo

IO es un neobanco peruano. Se requiere un sistema de emisión de tarjetas para nuevos clientes basado en eventos. Regla de negocio clave: **cada cliente puede tener como máximo una tarjeta activa**.

El sistema debe demostrar:
- Arquitectura event-driven con Kafka
- Retry exponencial con DLQ
- Idempotencia vía DynamoDB flags
- Monitoreo con logs estructurados JSON
- Despliegue local (Docker Compose) y en nube (AWS CDK)

---

## 2. Estructura del Monorepo

NestJS Native Workspace:

```
io-card-solution/
├── apps/
│   ├── card-issuer/        # API REST (Fastify adapter) — Productor Kafka
│   └── card-processor/     # Microservice Consumer — KafkaJS directo
├── libs/
│   └── shared/             # DTOs · CloudEvents · Entidades DynamoDB
├── infra/                  # AWS CDK (package.json propio, fuera del workspace Nest)
├── docker-compose.yml
├── nest-cli.json
├── package.json            # Dependencias compartidas
├── tsconfig.json           # paths: @shared/* → libs/shared/src/*
└── .env.example
```

**nest-cli.json:**
```json
{
  "monorepo": true,
  "root": "apps/card-issuer",
  "projects": {
    "card-issuer":    { "type": "application", "root": "apps/card-issuer",    "entryFile": "main" },
    "card-processor": { "type": "application", "root": "apps/card-processor", "entryFile": "main" },
    "shared":         { "type": "library",     "root": "libs/shared",         "entryFile": "index" }
  }
}
```

**tsconfig.json paths:**
```json
"paths": {
  "@shared/*": ["libs/shared/src/*"],
  "@shared":   ["libs/shared/src/index"]
}
```

---

## 3. Tecnologías

| Capa | Local (dev) | Docker Compose | AWS |
|------|-------------|----------------|-----|
| Framework | NestJS 10+ TypeScript 5.x | NestJS containers | ECS Fargate |
| Mensajería | Kafka (Docker externo) | Apache Kafka (Bitnami) | Amazon MSK |
| Base de datos | DynamoDB Local (Docker) | amazon/dynamodb-local | Amazon DynamoDB On-demand |
| IaC | — | docker-compose.yml | AWS CDK (TypeScript) |
| Validación | class-validator + DTOs | idem | idem |
| Logger | nestjs-pino (JSON) | idem | CloudWatch Logs |

---

## 4. card-issuer — Flujo Síncrono

### Endpoint
`POST /cards/issue`

### Request DTO (validado con class-validator)
```typescript
class IssueCardDto {
  customer: {
    documentType: 'DNI'          // exactamente "DNI"
    documentNumber: string       // 8 dígitos numéricos
    fullName: string
    age: number                  // >= 18
    email: string                // email válido RFC
  }
  product: {
    type: 'VISA'                 // solo "VISA"
    currency: 'PEN' | 'USD'
  }
  forceError: boolean            // flag para testing
}
```

### Lógica de Negocio (orden secuencial)

1. Validar DTO con class-validator → 400 si inválido
2. `GetItem` DynamoDB: PK = `CUSTOMER#<documentNumber>`
   - Si `hasCard = true` → **409**: `"Ya tienes una tarjeta activa"`
   - Si `isEvaluated = true` AND `nextEvaluationDate > Date.now()` → **403**: `"Aún no calificas, inténtalo en X días"`
3. `PutItem` DynamoDB: `{ PK, requestId, status: 'PENDING', hasCard: false, isEvaluated: false }`
4. Kafka produce → `io.card.requested.v1` (CloudEvent envelope)
5. Responder **202**: `{ requestId, status: 'PENDING' }`

---

## 5. card-processor — Flujo Asíncrono

### Consumer
- KafkaJS como **custom provider NestJS** (`onModuleInit` / `onApplicationShutdown`)
- Consumer group: `io-card-processor-group`
- Topic: `io.card.requested.v1`

### Motor de Reglas (simulado)
- Delay aleatorio: 200–500ms (`setTimeout`)
- Algoritmo: ~70% éxito por defecto
- `forceError: true` en payload → fuerza fallo siempre (para testing DLQ)

### Retry Exponencial (manual en código)
```
Intento 1 → falla → espera 1s
Intento 2 → falla → espera 2s
Intento 3 → falla → espera 4s
Intento 4 → DLQ
```
No delega a Kafka. Se gestiona dentro del consumer handler con `await sleep(delay)`.

### En caso APPROVED
1. Genera tarjeta: `{ pan: 16 dígitos, cvv: 3 dígitos, expDate: MM/YY }`
2. `PutItem` DynamoDB: `{ status: 'APPROVED', hasCard: true, isEvaluated: true, lastEvaluationDate: ISO, cardDetails: {...} }`
3. Publica `io.cards.issued.v1`

### En caso REJECTED
1. `PutItem` DynamoDB: `{ status: 'REJECTED', hasCard: false, isEvaluated: true, lastEvaluationDate: ISO, nextEvaluationDate: now + 30 días (TTL) }`
2. Publica `io.cards.issued.v1` (con status REJECTED)

### En caso DLQ (agotados reintentos)
1. Publica `io.card.requested.v1.dlq`: `{ reason, attempts: 3, originalPayload }`

---

## 6. Kafka Topics

| Topic | Productor | Consumidor | Propósito |
|-------|-----------|------------|-----------|
| `io.card.requested.v1` | card-issuer | card-processor | Solicitudes pendientes |
| `io.cards.issued.v1` | card-processor | (listener futuro) | Resultado de emisión |
| `io.card.requested.v1.dlq` | card-processor | (alertas) | Fallos tras max reintentos |

---

## 7. CloudEvent Schema

```typescript
interface CardEvent<T> {
  id: number        // autoincremental por evento en la ejecución
  source: string    // UUID = requestId (identifica el flujo completo)
  type: string      // 'io.card.requested.v1' | 'io.cards.issued.v1' | ...
  data: T & {
    error?: { message: string; code: string }
  }
}
```

---

## 8. DynamoDB Table: `io-cards`

| Atributo | Tipo | Valores | Propósito |
|----------|------|---------|-----------|
| PK | String | `CUSTOMER#<DNI>` | Partition Key — unicidad por cliente |
| requestId | String | UUID v4 | Trazabilidad del flujo Kafka |
| status | String | `PENDING` \| `APPROVED` \| `REJECTED` | Estado actual |
| hasCard | Boolean | true/false | Bloqueo rápido en card-issuer |
| isEvaluated | Boolean | true/false | Flag de evaluación completada |
| lastEvaluationDate | String | ISO 8601 | Auditoría |
| nextEvaluationDate | Number | Unix timestamp | **TTL DynamoDB** — now + 30d si REJECTED |
| cardDetails | Map | `{ pan, cvv, expDate }` | Solo presente si APPROVED |

**TTL:** `nextEvaluationDate` configurado como TTL attribute → DynamoDB elimina el registro automáticamente al expirar, permitiendo re-solicitud.

---

## 9. Docker Compose

```yaml
services:
  zookeeper:
    image: bitnami/zookeeper:3.8
    environment: { ALLOW_ANONYMOUS_LOGIN: yes }

  kafka:
    image: bitnami/kafka:3.5
    depends_on: [zookeeper]
    ports: ["9092:9092"]
    environment:
      KAFKA_CFG_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      ALLOW_PLAINTEXT_LISTENER: yes

  dynamodb-local:
    image: amazon/dynamodb-local:latest
    ports: ["8000:8000"]
    command: ["-jar", "DynamoDBLocal.jar", "-sharedDb"]

  card-issuer:
    build: { context: ., dockerfile: apps/card-issuer/Dockerfile }
    ports: ["3001:3001"]
    depends_on: [kafka, dynamodb-local]
    environment:
      KAFKA_BROKER: kafka:9092
      DYNAMO_ENDPOINT: http://dynamodb-local:8000
      PORT: 3001

  card-processor:
    build: { context: ., dockerfile: apps/card-processor/Dockerfile }
    depends_on: [kafka, dynamodb-local]
    environment:
      KAFKA_BROKER: kafka:9092
      DYNAMO_ENDPOINT: http://dynamodb-local:8000
```

---

## 10. Monitoreo

### Opción A (implementada): Logs estructurados JSON
- **Library:** `nestjs-pino`
- **Campos mínimos por log:** `requestId`, `documentNumber`, `topic`, `attempt`, `status`, `latency_ms`
- **Eventos logueados:**
  - `emit_attempt` — cada intento del processor
  - `emit_success` — tarjeta emitida con éxito
  - `emit_retry` — reintento con delay
  - `emit_dlq` — publicación al DLQ
  - `card_blocked` — cliente ya tiene tarjeta
  - `card_cooldown` — cliente en período de espera

### AWS CloudWatch (producción)
- Log groups: `/io/card-issuer`, `/io/card-processor`
- Métricas: `dlq_count`, `retry_count`, `success_rate`, `p95_latency`
- Alarmas: `dlq_count > 0` → notificación

### Opcional (si hay tiempo): Kafka UI (Provectus)
Agregar a docker-compose.yml como servicio adicional.

---

## 11. AWS CDK — Stacks

### VpcStack
- VPC con 2 AZs
- Subnets privadas para ECS y MSK
- Security Groups: issuer ↔ MSK, processor ↔ MSK, issuer ↔ DynamoDB

### ServicesStack
- ECS Cluster Fargate
- ECR repos: `io/card-issuer`, `io/card-processor`
- Task Definitions con env vars desde SSM Parameter Store
- API Gateway (REST) → ALB → card-issuer ECS service

### DataStack
- MSK (Kafka managed) — mismos topics que local
- DynamoDB `io-cards` On-demand con TTL habilitado en `nextEvaluationDate`
- CloudWatch log groups + dashboard + alarmas

---

## 12. Fases de Implementación

1. **Fase 1:** Docker Compose — Kafka + DynamoDB Local levantados y saludables
2. **Fase 2:** Monorepo NestJS — scaffold `nest new --monorepo` + libs/shared
3. **Fase 3:** card-issuer — endpoint, validación, DynamoDB check, Kafka produce
4. **Fase 4:** card-processor — KafkaJS consumer, retry, APPROVED/REJECTED, DLQ
5. **Fase 5:** Integración end-to-end local
6. **Fase 6:** AWS CDK — infra/ stacks + deploy
