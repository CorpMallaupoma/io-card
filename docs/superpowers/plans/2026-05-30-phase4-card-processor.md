# Phase 4 — card-processor: Consumer + Retry + DLQ Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implementar el card-processor como NestJS consumer de Kafka con motor de reglas simulado, retry exponencial 1s→2s→4s (máx 3 reintentos), generación de tarjeta (PAN/CVV/expDate), update DynamoDB a APPROVED, y publicación a `io.cards.issued.v1` o `io.card.requested.v1.dlq`.

**Architecture:** KafkaConsumerService (custom provider, lifecycle hooks) escucha `io.card.requested.v1` y delega cada mensaje a ProcessorService. ProcessorService orquesta: simulación de carga → motor de reglas → retry exponencial manual → éxito (DynamoDB + issued.v1) o DLQ. KafkaProducerService y DynamoService siguen el mismo patrón que card-issuer. card-processor no expone HTTP — usa `app.init()` sin `listen()`.

**Tech Stack:** NestJS 11 · KafkaJS · @aws-sdk/lib-dynamodb · nestjs-pino · Jest (mocks + spy en sleep/rulesEngine)

---

## Mapa de archivos

| Archivo | Acción | Responsabilidad |
|---------|--------|-----------------|
| `apps/card-processor/src/main.ts` | Modificar | Bootstrap con pino, app.init() sin HTTP |
| `apps/card-processor/src/app.module.ts` | Crear | ConfigModule + LoggerModule + ProcessorModule |
| `apps/card-processor/src/dynamo/dynamo.module.ts` | Crear | Exporta DynamoService |
| `apps/card-processor/src/dynamo/dynamo.service.ts` | Crear | getByPk + put (mismo patrón card-issuer) |
| `apps/card-processor/src/kafka/kafka.module.ts` | Crear | Exporta KafkaProducerService |
| `apps/card-processor/src/kafka/kafka.producer.ts` | Crear | Produce a issued.v1 y dlq |
| `apps/card-processor/src/kafka/kafka.consumer.ts` | Crear | Custom provider KafkaJS consumer |
| `apps/card-processor/src/processor/processor.service.spec.ts` | Crear | Unit tests TDD |
| `apps/card-processor/src/processor/processor.service.ts` | Crear | Lógica: retry + card gen + DynamoDB + Kafka |
| `apps/card-processor/src/processor/processor.module.ts` | Crear | Agrupa ProcessorService + KafkaConsumerService |
| `apps/card-processor/src/card-processor.module.ts` | Eliminar | Default de NestJS, no se usa |
| `apps/card-processor/src/card-processor.controller.ts` | Eliminar | Default de NestJS |
| `apps/card-processor/src/card-processor.service.ts` | Eliminar | Default de NestJS |
| `apps/card-processor/src/card-processor.controller.spec.ts` | Eliminar | Default de NestJS |

---

## Task 1: Limpiar defaults y crear app.module.ts + main.ts

**Files:**
- Delete: archivos default card-processor.*
- Create: `apps/card-processor/src/app.module.ts`
- Modify: `apps/card-processor/src/main.ts`

- [ ] **Step 1: Eliminar archivos default generados por NestJS**

```powershell
$base = "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-processor\src"

# Elimina los archivos de ejemplo del scaffold (no los necesitamos)
Remove-Item "$base\card-processor.controller.ts"      -ErrorAction SilentlyContinue
Remove-Item "$base\card-processor.service.ts"         -ErrorAction SilentlyContinue
Remove-Item "$base\card-processor.controller.spec.ts" -ErrorAction SilentlyContinue
Remove-Item "$base\card-processor.module.ts"          -ErrorAction SilentlyContinue
Write-Host "Archivos default eliminados"
```

- [ ] **Step 2: Crear `app.module.ts`**

Crear `apps/card-processor/src/app.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { ProcessorModule } from './processor/processor.module';

@Module({
  imports: [
    // ConfigModule carga .env y expone ConfigService globalmente
    ConfigModule.forRoot({ isGlobal: true }),

    // Logger pino: JSON estructurado en producción, legible en dev
    LoggerModule.forRoot({
      pinoHttp: {
        transport: process.env.NODE_ENV !== 'production'
          ? { target: 'pino-pretty', options: { singleLine: true } }
          : undefined,
      },
    }),

    // ProcessorModule orquesta consumer, producer y lógica de negocio
    ProcessorModule,
  ],
})
export class AppModule {}
```

- [ ] **Step 3: Reemplazar `main.ts`**

Sobreescribir `apps/card-processor/src/main.ts`:

```typescript
import { NestFactory } from '@nestjs/core';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, {
    bufferLogs: true,   // Acumula logs hasta que pino esté listo
  });

  // Logger pino reemplaza el logger default de NestJS
  app.useLogger(app.get(Logger));

  // app.init() sin app.listen(): card-processor NO expone HTTP
  // Es un consumer puro — su punto de entrada es el Kafka consumer
  await app.init();
}

bootstrap();
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git rm --cached `
  apps/card-processor/src/card-processor.controller.ts `
  apps/card-processor/src/card-processor.service.ts `
  apps/card-processor/src/card-processor.controller.spec.ts `
  apps/card-processor/src/card-processor.module.ts 2>$null   # Elimina del tracking git
git add apps/card-processor/src/app.module.ts apps/card-processor/src/main.ts
git commit -m "feat(card-processor): bootstrap app.module with pino, remove defaults"
```

---

## Task 2: DynamoModule (card-processor)

**Files:**
- Create: `apps/card-processor/src/dynamo/dynamo.module.ts`
- Create: `apps/card-processor/src/dynamo/dynamo.service.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del módulo DynamoDB para card-processor
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-processor\src\dynamo"
```

- [ ] **Step 2: Crear `dynamo.service.ts`**

Crear `apps/card-processor/src/dynamo/dynamo.service.ts`:

```typescript
import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand } from '@aws-sdk/lib-dynamodb';
import { CardEntity } from '@shared';

@Injectable()
export class DynamoService implements OnModuleInit {
  private readonly logger = new Logger(DynamoService.name);
  private client: DynamoDBDocumentClient;
  private tableName: string;

  constructor(private readonly config: ConfigService) {}

  onModuleInit() {
    const rawClient = new DynamoDBClient({
      region:   this.config.get<string>('DYNAMO_REGION', 'us-east-1'),
      endpoint: this.config.get<string>('DYNAMO_ENDPOINT'),  // http://localhost:8000 en local
      credentials: {
        accessKeyId:     this.config.get<string>('DYNAMO_ACCESS_KEY_ID', 'local'),
        secretAccessKey: this.config.get<string>('DYNAMO_SECRET_ACCESS_KEY', 'local'),
      },
    });
    this.client    = DynamoDBDocumentClient.from(rawClient);
    this.tableName = this.config.get<string>('DYNAMO_TABLE_NAME', 'io-cards');
    this.logger.log(`DynamoDB conectado a ${this.config.get('DYNAMO_ENDPOINT') ?? 'AWS'}`);
  }

  async getByPk(pk: string): Promise<CardEntity | null> {
    const result = await this.client.send(
      new GetCommand({ TableName: this.tableName, Key: { PK: pk } }),
    );
    return (result.Item as CardEntity) ?? null;
  }

  // PutItem sobreescribe el item completo (upsert) — usado para actualizar a APPROVED
  async put(item: Partial<CardEntity> & { PK: string }): Promise<void> {
    await this.client.send(
      new PutCommand({ TableName: this.tableName, Item: item }),
    );
  }
}
```

- [ ] **Step 3: Crear `dynamo.module.ts`**

Crear `apps/card-processor/src/dynamo/dynamo.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { DynamoService } from './dynamo.service';

@Module({
  providers: [DynamoService],
  exports:   [DynamoService],   // Exportado para que ProcessorModule lo use
})
export class DynamoModule {}
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-processor/src/dynamo/
git commit -m "feat(card-processor): add DynamoModule"
```

---

## Task 3: KafkaModule — producer para issued.v1 y dlq

**Files:**
- Create: `apps/card-processor/src/kafka/kafka.module.ts`
- Create: `apps/card-processor/src/kafka/kafka.producer.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del módulo Kafka para card-processor
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-processor\src\kafka"
```

- [ ] **Step 2: Crear `kafka.producer.ts`**

Crear `apps/card-processor/src/kafka/kafka.producer.ts`:

```typescript
import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Producer } from 'kafkajs';
import { CardEvent } from '@shared';

@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaProducerService.name);
  private producer: Producer;
  private eventCounter = 0;

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    const kafka = new Kafka({
      clientId: 'card-processor',   // Identifica este servicio en los logs de Kafka
      brokers:  [this.config.get<string>('KAFKA_BROKER', 'localhost:9094')],
    });
    this.producer = kafka.producer();
    await this.producer.connect();
    this.logger.log('Kafka producer (card-processor) conectado');
  }

  async onModuleDestroy() {
    // Desconexión limpia: garantiza que los mensajes en vuelo se entreguen
    await this.producer.disconnect();
  }

  async publish<T>(
    topic: string,
    event: { source: string; type: string; data: T },
  ): Promise<CardEvent<T>> {
    this.eventCounter++;
    const cloudEvent: CardEvent<T> = {
      id:     this.eventCounter,
      source: event.source,
      type:   event.type,
      data:   event.data,
    };
    await this.producer.send({
      topic,
      messages: [{ key: event.source, value: JSON.stringify(cloudEvent) }],
    });
    this.logger.log({ msg: 'event_published', topic, eventId: this.eventCounter, source: event.source });
    return cloudEvent;
  }
}
```

- [ ] **Step 3: Crear `kafka.module.ts`**

Crear `apps/card-processor/src/kafka/kafka.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { KafkaProducerService } from './kafka.producer';

@Module({
  providers: [KafkaProducerService],
  exports:   [KafkaProducerService],   // Exportado para que ProcessorModule lo inyecte
})
export class KafkaModule {}
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-processor/src/kafka/kafka.producer.ts apps/card-processor/src/kafka/kafka.module.ts
git commit -m "feat(card-processor): add KafkaProducerModule for issued.v1 and dlq"
```

---

## Task 4: ProcessorService — TDD (tests primero, implementación después)

**Files:**
- Create: `apps/card-processor/src/processor/processor.service.spec.ts`
- Create: `apps/card-processor/src/processor/processor.service.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del ProcessorModule dentro de card-processor
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-processor\src\processor"
```

- [ ] **Step 2: Escribir los tests ANTES de implementar**

Crear `apps/card-processor/src/processor/processor.service.spec.ts`:

```typescript
import { Test } from '@nestjs/testing';
import { ProcessorService } from './processor.service';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { CardEvent, CardEventData, TOPICS } from '@shared';

const mockDynamo = { put: jest.fn(), getByPk: jest.fn() };
const mockKafka  = { publish: jest.fn() };

// Evento base reutilizado en todos los tests
const baseEvent: CardEvent<CardEventData> = {
  id:     1,
  source: 'test-uuid-001',
  type:   TOPICS.CARD_REQUESTED,
  data: {
    requestId:  'test-uuid-001',
    customer:   { documentType: 'DNI', documentNumber: '12345678', fullName: 'Test', age: 25, email: 'test@test.com' },
    product:    { type: 'VISA', currency: 'PEN' },
    status:     'PENDING',
    forceError: false,
  },
};

describe('ProcessorService', () => {
  let service: ProcessorService;

  beforeEach(async () => {
    const module = await Test.createTestingModule({
      providers: [
        ProcessorService,
        { provide: DynamoService,        useValue: mockDynamo },
        { provide: KafkaProducerService, useValue: mockKafka  },
      ],
    }).compile();
    service = module.get(ProcessorService);
    jest.clearAllMocks();

    // Mock sleep para que los tests no esperen 1s, 2s, 4s reales
    jest.spyOn(service as any, 'sleep').mockResolvedValue(undefined);
  });

  describe('handleCardRequested — camino feliz', () => {
    it('actualiza DynamoDB a APPROVED y publica a CARD_ISSUED en éxito', async () => {
      // Fuerza éxito en el motor de reglas
      jest.spyOn(service as any, 'rulesEngine').mockReturnValue(true);
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // DynamoDB actualizado con status APPROVED y hasCard=true
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({
          PK:          'CUSTOMER#12345678',
          status:      'APPROVED',
          hasCard:     true,
          isEvaluated: true,
        }),
      );

      // Datos de tarjeta generados correctamente
      const putArg = mockDynamo.put.mock.calls[0][0];
      expect(putArg.cardDetails.pan).toMatch(/^\d{16}$/);     // 16 dígitos numéricos
      expect(putArg.cardDetails.cvv).toMatch(/^\d{3}$/);      // 3 dígitos numéricos
      expect(putArg.cardDetails.expDate).toMatch(/^\d{2}\/\d{2}$/); // MM/YY

      // Publicado al tópico correcto
      expect(mockKafka.publish).toHaveBeenCalledWith(
        TOPICS.CARD_ISSUED,
        expect.objectContaining({ source: 'test-uuid-001', type: TOPICS.CARD_ISSUED }),
      );
    });
  });

  describe('handleCardRequested — retry + DLQ', () => {
    it('publica al DLQ con 4 intentos cuando forceError=true', async () => {
      // forceError=true: el motor de reglas siempre falla (sin mock de rulesEngine)
      const event = { ...baseEvent, data: { ...baseEvent.data, forceError: true } };
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(event);

      // DynamoDB nunca fue actualizado (nunca hubo éxito)
      expect(mockDynamo.put).not.toHaveBeenCalled();

      // Publicado al DLQ con razón, intentos y payload original
      expect(mockKafka.publish).toHaveBeenCalledWith(
        TOPICS.CARD_DLQ,
        expect.objectContaining({
          type: TOPICS.CARD_DLQ,
          data: expect.objectContaining({
            attempts:        4,              // 1 original + 3 reintentos
            originalPayload: event.data,
          }),
        }),
      );
    });

    it('tiene éxito en el 2do intento después de 1 fallo', async () => {
      // Primera llamada a rulesEngine falla, segunda tiene éxito
      jest.spyOn(service as any, 'rulesEngine')
        .mockReturnValueOnce(false)   // intento 1: falla
        .mockReturnValueOnce(true);   // intento 2: éxito

      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // Después del retry, DynamoDB se actualiza a APPROVED
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({ status: 'APPROVED' }),
      );
      expect(mockKafka.publish).toHaveBeenCalledWith(TOPICS.CARD_ISSUED, expect.anything());
    });

    it('usa delays exponenciales 1s → 2s → 4s entre reintentos', async () => {
      // Siempre falla para agotar todos los reintentos
      jest.spyOn(service as any, 'rulesEngine').mockReturnValue(false);
      const sleepSpy = jest.spyOn(service as any, 'sleep').mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // Filtra solo los delays de retry (>= 1000ms), ignora la simulación de carga (200-500ms)
      const retryDelays = sleepSpy.mock.calls
        .map(([ms]) => ms)
        .filter(ms => ms >= 1000);

      expect(retryDelays).toEqual([1000, 2000, 4000]);  // Backoff exponencial correcto
    });
  });

  describe('generateCard', () => {
    it('genera tarjeta con PAN de 16 dígitos, CVV de 3 dígitos y expDate MM/YY', () => {
      const card = (service as any).generateCard();
      expect(card.pan).toMatch(/^\d{16}$/);
      expect(card.cvv).toMatch(/^\d{3}$/);
      expect(card.expDate).toMatch(/^\d{2}\/\d{2}$/);
    });
  });
});
```

- [ ] **Step 3: Ejecutar tests y verificar que FALLAN**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Ejecuta solo los tests del processor — deben fallar porque la implementación no existe
npx jest apps/card-processor/src/processor/processor.service.spec.ts --no-coverage 2>&1 | Select-Object -Last 6
```

Expected: error `Cannot find module './processor.service'`

- [ ] **Step 4: Implementar `processor.service.ts`**

Crear `apps/card-processor/src/processor/processor.service.ts`:

```typescript
import { Injectable, Logger } from '@nestjs/common';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { CardEvent, CardEventData, TOPICS } from '@shared';

const MAX_RETRIES    = 3;
const RETRY_DELAYS   = [1000, 2000, 4000] as const;  // Backoff exponencial: 1s, 2s, 4s

@Injectable()
export class ProcessorService {
  private readonly logger = new Logger(ProcessorService.name);

  constructor(
    private readonly dynamo:    DynamoService,
    private readonly producer:  KafkaProducerService,
  ) {}

  async handleCardRequested(event: CardEvent<CardEventData>): Promise<void> {
    const { data }      = event;
    const { requestId, customer } = data;
    const pk            = `CUSTOMER#${customer.documentNumber}`;
    let lastError: Error;

    // Loop: 1 intento original + MAX_RETRIES reintentos = MAX_RETRIES+1 intentos en total
    for (let attempt = 1; attempt <= MAX_RETRIES + 1; attempt++) {
      try {
        this.logger.log({ msg: 'emit_attempt', attempt, requestId, pk });

        // Simula latencia de servicio externo (200-500ms)
        await this.sleep(this.randomBetween(200, 500));

        // Motor de reglas: random 70% éxito o forceError para testing del DLQ
        if (!this.rulesEngine(data.forceError)) {
          throw new Error('Simulated rules engine failure');
        }

        // Genera los datos de la tarjeta
        const cardDetails = this.generateCard();

        // Actualiza DynamoDB con estado APPROVED y detalles de la tarjeta
        await this.dynamo.put({
          PK:                pk,
          requestId,
          status:            'APPROVED',
          hasCard:           true,    // Bloquea futuras solicitudes en card-issuer
          isEvaluated:       true,
          lastEvaluationDate: new Date().toISOString(),
          cardDetails,
        });

        // Publica evento de éxito con el envelope CloudEvents
        await this.producer.publish(TOPICS.CARD_ISSUED, {
          source: requestId,
          type:   TOPICS.CARD_ISSUED,
          data:   { ...data, status: 'APPROVED', cardDetails } as any,
        });

        this.logger.log({ msg: 'emit_success', requestId, attempt, pk });
        return;   // Salida exitosa del loop

      } catch (err) {
        lastError = err as Error;
        this.logger.warn({ msg: 'emit_retry', attempt, requestId, error: lastError.message });

        // Si aún quedan reintentos, esperar el delay correspondiente
        if (attempt <= MAX_RETRIES) {
          const delay = RETRY_DELAYS[attempt - 1]; // 1s, 2s, 4s
          this.logger.warn({ msg: 'emit_retry_wait', delay_ms: delay, requestId });
          await this.sleep(delay);
        }
      }
    }

    // Todos los reintentos agotados → publicar al Dead Letter Queue
    this.logger.error({ msg: 'emit_dlq', requestId, attempts: MAX_RETRIES + 1 });
    await this.producer.publish(TOPICS.CARD_DLQ, {
      source: requestId,
      type:   TOPICS.CARD_DLQ,
      data: {
        reason:          lastError?.message ?? 'Unknown error',
        attempts:        MAX_RETRIES + 1,           // 4 intentos totales
        originalPayload: data,                       // Payload original para reprocesamiento manual
      } as any,
    });
  }

  // Motor de reglas simulado: 70% éxito, forceError=true fuerza siempre el fallo
  protected rulesEngine(forceError: boolean): boolean {
    if (forceError) return false;
    return Math.random() < 0.7;
  }

  // Genera los datos de la tarjeta bancaria
  protected generateCard(): { pan: string; cvv: string; expDate: string } {
    const pad  = (n: number, len: number) => String(n).padStart(len, '0');
    const pan  = Array.from({ length: 16 }, () => Math.floor(Math.random() * 10)).join('');
    const cvv  = Array.from({ length: 3  }, () => Math.floor(Math.random() * 10)).join('');
    const now  = new Date();
    const expDate = `${pad(now.getMonth() + 1, 2)}/${pad((now.getFullYear() + 3) % 100, 2)}`;
    return { pan, cvv, expDate };
  }

  protected sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  private randomBetween(min: number, max: number): number {
    return Math.floor(Math.random() * (max - min + 1)) + min;
  }
}
```

- [ ] **Step 5: Ejecutar tests y verificar que PASAN**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Ejecuta con verbose para ver cada test individualmente
npx jest apps/card-processor/src/processor/processor.service.spec.ts --no-coverage --verbose 2>&1
```

Expected:
```
PASS  apps/card-processor/src/processor/processor.service.spec.ts
  ProcessorService
    handleCardRequested — camino feliz
      ✓ actualiza DynamoDB a APPROVED y publica a CARD_ISSUED en éxito
    handleCardRequested — retry + DLQ
      ✓ publica al DLQ con 4 intentos cuando forceError=true
      ✓ tiene éxito en el 2do intento después de 1 fallo
      ✓ usa delays exponenciales 1s → 2s → 4s entre reintentos
    generateCard
      ✓ genera tarjeta con PAN de 16 dígitos, CVV de 3 dígitos y expDate MM/YY

Tests: 5 passed, 5 total
```

- [ ] **Step 6: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-processor/src/processor/processor.service.spec.ts apps/card-processor/src/processor/processor.service.ts
git commit -m "feat(card-processor): ProcessorService with retry+DLQ — 5 TDD tests passing"
```

---

## Task 5: KafkaConsumerService + ProcessorModule

**Files:**
- Create: `apps/card-processor/src/kafka/kafka.consumer.ts`
- Create: `apps/card-processor/src/processor/processor.module.ts`

- [ ] **Step 1: Crear `kafka.consumer.ts`**

Crear `apps/card-processor/src/kafka/kafka.consumer.ts`:

```typescript
import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Consumer } from 'kafkajs';
import { ProcessorService } from '../processor/processor.service';
import { CardEvent, CardEventData, TOPICS } from '@shared';

@Injectable()
export class KafkaConsumerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaConsumerService.name);
  private consumer: Consumer;

  constructor(
    private readonly config:    ConfigService,
    private readonly processor: ProcessorService,  // Inyectado desde ProcessorModule
  ) {}

  async onModuleInit() {
    const kafka = new Kafka({
      clientId: 'card-processor',
      brokers:  [this.config.get<string>('KAFKA_BROKER', 'localhost:9094')],
    });

    this.consumer = kafka.consumer({
      // Consumer group: todos los instancias del processor comparten trabajo (particionado)
      groupId: this.config.get<string>('KAFKA_GROUP_ID', 'io-card-processor-group'),
    });

    await this.consumer.connect();

    await this.consumer.subscribe({
      topic:         TOPICS.CARD_REQUESTED,  // io.card.requested.v1
      fromBeginning: false,                  // Solo mensajes nuevos tras el arranque
    });

    await this.consumer.run({
      eachMessage: async ({ message, partition }) => {
        const raw = message.value?.toString();
        if (!raw) return;   // Mensaje vacío — ignorar

        const event: CardEvent<CardEventData> = JSON.parse(raw);
        this.logger.log({
          msg:       'event_received',
          topic:     TOPICS.CARD_REQUESTED,
          partition,
          source:    event.source,
          eventId:   event.id,
          requestId: event.data.requestId,
        });

        // Delega todo el procesamiento al ProcessorService (retry + DLQ incluidos)
        await this.processor.handleCardRequested(event);
      },
    });

    this.logger.log(`Kafka consumer escuchando ${TOPICS.CARD_REQUESTED}`);
  }

  async onModuleDestroy() {
    // Cierre limpio: KafkaJS espera que el consumer libere las particiones antes de salir
    await this.consumer.disconnect();
  }
}
```

- [ ] **Step 2: Crear `processor.module.ts`**

Crear `apps/card-processor/src/processor/processor.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { ProcessorService } from './processor.service';
import { KafkaConsumerService } from '../kafka/kafka.consumer';
import { DynamoModule } from '../dynamo/dynamo.module';
import { KafkaModule } from '../kafka/kafka.module';

@Module({
  imports: [
    DynamoModule,   // Provee DynamoService → inyectado en ProcessorService
    KafkaModule,    // Provee KafkaProducerService → inyectado en ProcessorService
  ],
  providers: [
    ProcessorService,     // Lógica de negocio: retry + card gen + DynamoDB + Kafka publish
    KafkaConsumerService, // Consumer KafkaJS: escucha topic y delega a ProcessorService
  ],
})
export class ProcessorModule {}
```

- [ ] **Step 3: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-processor/src/kafka/kafka.consumer.ts apps/card-processor/src/processor/processor.module.ts
git commit -m "feat(card-processor): add KafkaConsumerService and ProcessorModule"
```

---

## Task 6: Smoke test end-to-end completo

**Files:** sin cambios — verificación con ambos servicios corriendo

- [ ] **Step 1: Verificar que Docker Compose está corriendo**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
docker compose up -d        # Levanta si no está corriendo
docker compose ps           # Verifica que kafka y dynamodb-local están healthy
```

Expected: `io-kafka` y `io-dynamodb-local` en `Up (healthy)`.

- [ ] **Step 2: Verificar TypeScript del card-processor**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Chequea tipos sin generar archivos — detecta errores antes de arrancar
npx tsc --project apps/card-processor/tsconfig.app.json --noEmit 2>&1
```

Expected: sin output (sin errores de tipos).

- [ ] **Step 3: Arrancar card-processor en terminal separada**

En una terminal PowerShell:
```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Arranca el consumer en modo watch (hot-reload)
npx nest start card-processor --watch
```

Expected en consola:
```
[card-processor] DynamoDB conectado a http://localhost:8000
[card-processor] Kafka producer (card-processor) conectado
[card-processor] Kafka consumer escuchando io.card.requested.v1
```

- [ ] **Step 4: Arrancar card-issuer en otra terminal**

En otra terminal PowerShell:
```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
npx nest start card-issuer --watch
```

Expected:
```
[card-issuer] Kafka producer conectado
[card-issuer] Nest application successfully started
```

- [ ] **Step 5: Smoke test — flujo exitoso (forceError=false)**

En una tercera terminal:
```powershell
# Solicita emisión de tarjeta para un cliente nuevo
# forceError=false → el motor de reglas puede tener éxito (70% probabilidad)
Invoke-RestMethod -Method POST -Uri "http://localhost:3001/cards/issue" `
  -ContentType "application/json" `
  -Body '{"customer":{"documentType":"DNI","documentNumber":"87654321","fullName":"Maria Lopez","age":30,"email":"maria@test.com"},"product":{"type":"VISA","currency":"USD"},"forceError":false}' |
  ConvertTo-Json
```

Expected: `{ "requestId": "<uuid>", "status": "PENDING" }`

En la terminal del card-processor ver logs similares a:
```
emit_attempt attempt=1 requestId=<uuid>
emit_success requestId=<uuid> attempt=1
```

Y en Kafka verificar el evento en `io.cards.issued.v1`:
```powershell
# Consume 1 mensaje del topic de éxito para ver el resultado
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic io.cards.issued.v1 `
  --from-beginning --max-messages 1 --timeout-ms 5000 2>&1
```

Expected: JSON con `status: "APPROVED"` y `cardDetails: { pan, cvv, expDate }`.

- [ ] **Step 6: Smoke test — flujo DLQ (forceError=true)**

```powershell
# Solicita con forceError=true → garantiza que agote todos los reintentos y llegue al DLQ
Invoke-RestMethod -Method POST -Uri "http://localhost:3001/cards/issue" `
  -ContentType "application/json" `
  -Body '{"customer":{"documentType":"DNI","documentNumber":"11111111","fullName":"Error Test","age":22,"email":"error@test.com"},"product":{"type":"VISA","currency":"PEN"},"forceError":true}' |
  ConvertTo-Json
```

En la terminal del card-processor ver los 4 intentos y el DLQ:
```
emit_attempt attempt=1 ...
emit_retry   attempt=1 ...
emit_retry_wait delay_ms=1000 ...
emit_attempt attempt=2 ...
emit_retry   attempt=2 ...
emit_retry_wait delay_ms=2000 ...
emit_attempt attempt=3 ...
emit_retry   attempt=3 ...
emit_retry_wait delay_ms=4000 ...
emit_attempt attempt=4 ...
emit_dlq     attempts=4 ...
```

Verificar mensaje en el DLQ:
```powershell
# Consume el mensaje del DLQ para ver razón, intentos y payload original
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic io.card.requested.v1.dlq `
  --from-beginning --max-messages 1 --timeout-ms 5000 2>&1
```

Expected: JSON con `{ reason, attempts: 4, originalPayload: { ... forceError: true } }`.

- [ ] **Step 7: Verificar DynamoDB — item APPROVED**

```powershell
# Lee el item del cliente exitoso para confirmar actualización en DynamoDB
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local -e AWS_SECRET_ACCESS_KEY=local -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb get-item `
  --endpoint-url http://dynamodb-local:8000 `
  --table-name io-cards `
  --key '{"PK":{"S":"CUSTOMER#87654321"}}' 2>&1   # PK del cliente que tuvo éxito
```

Expected: item con `status: APPROVED`, `hasCard: true`, `cardDetails: { pan, cvv, expDate }`.

- [ ] **Step 8: Commit final**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add docs/
git commit -m "feat(card-processor): phase 4 complete - consumer + retry + DLQ operational"
```

---

## Resumen de la Fase 4

| Componente | Estado |
|------------|--------|
| `KafkaConsumerService` — escucha `io.card.requested.v1` | ✅ |
| Motor de reglas simulado (70% éxito + forceError flag) | ✅ |
| Retry exponencial 1s → 2s → 4s (máx 3 reintentos) | ✅ |
| Generación de tarjeta (PAN 16d · CVV 3d · expDate MM/YY) | ✅ |
| DynamoDB actualizado a APPROVED con cardDetails | ✅ |
| Publica `io.cards.issued.v1` en éxito | ✅ |
| Publica `io.card.requested.v1.dlq` tras agotar reintentos | ✅ |
| 5 unit tests TDD pasando | ✅ |

**Siguiente fase:** Fase 5 — integración end-to-end completa + README con instrucciones de ejecución.
