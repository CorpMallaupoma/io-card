# Phase 3 — card-issuer: POST /cards/issue Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implementar el endpoint `POST /cards/issue` en card-issuer con validación de DTOs, verificación de reglas de negocio en DynamoDB y publicación de eventos CloudEvents a Kafka.

**Architecture:** Tres módulos desacoplados en card-issuer: `DynamoModule` (cliente DynamoDB), `KafkaModule` (producer KafkaJS), `CardsModule` (controller + service con la lógica). Los contratos compartidos (DTOs, eventos, entidades) viven en `libs/shared` e importados con el alias `@shared`. El service orquesta: check DynamoDB → put PENDING → publish Kafka.

**Tech Stack:** NestJS 11 · class-validator · class-transformer · @aws-sdk/lib-dynamodb · kafkajs · nestjs-pino · uuid · Jest (unit tests con mocks)

---

## Mapa de archivos

| Archivo | Acción | Responsabilidad |
|---------|--------|-----------------|
| `libs/shared/src/dto/issue-card.dto.ts` | Crear | DTO validado: customer, product, forceError |
| `libs/shared/src/events/card.events.ts` | Crear | CloudEvent interface + TOPICS constantes |
| `libs/shared/src/entities/card.entity.ts` | Crear | Interface del item DynamoDB |
| `libs/shared/src/index.ts` | Modificar | Barrel export de todo shared |
| `apps/card-issuer/src/dynamo/dynamo.module.ts` | Crear | Exporta DynamoService |
| `apps/card-issuer/src/dynamo/dynamo.service.ts` | Crear | getByPk + put sobre DynamoDB |
| `apps/card-issuer/src/kafka/kafka.module.ts` | Crear | Exporta KafkaProducerService |
| `apps/card-issuer/src/kafka/kafka.producer.ts` | Crear | KafkaJS producer, publish() con CloudEvent |
| `apps/card-issuer/src/cards/cards.service.spec.ts` | Crear | Unit tests CardsService (TDD) |
| `apps/card-issuer/src/cards/cards.service.ts` | Crear | Lógica de negocio: check → put → publish |
| `apps/card-issuer/src/cards/cards.controller.ts` | Crear | POST /cards/issue handler |
| `apps/card-issuer/src/cards/cards.module.ts` | Crear | Agrupa controller + service + imports |
| `apps/card-issuer/src/main.ts` | Modificar | ValidationPipe global + Logger pino |
| `apps/card-issuer/src/app.module.ts` | Modificar | Wire ConfigModule, LoggerModule, DynamoModule, KafkaModule, CardsModule |
| `apps/card-issuer/src/app.controller.ts` | Eliminar | No se necesita el default |
| `apps/card-issuer/src/app.service.ts` | Eliminar | No se necesita el default |
| `apps/card-issuer/src/app.controller.spec.ts` | Eliminar | Test del default, no aplica |

---

## Task 1: libs/shared — Contratos compartidos (DTOs, Events, Entities)

**Files:**
- Create: `libs/shared/src/dto/issue-card.dto.ts`
- Create: `libs/shared/src/events/card.events.ts`
- Create: `libs/shared/src/entities/card.entity.ts`
- Modify: `libs/shared/src/index.ts`

- [ ] **Step 1: Crear carpetas en libs/shared**

```powershell
# Crea los subdirectorios que contendrán los contratos de la librería shared
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src\dto"
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src\events"
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src\entities"
```

- [ ] **Step 2: Crear `issue-card.dto.ts`**

Crear `libs/shared/src/dto/issue-card.dto.ts`:

```typescript
import {
  IsString, IsEmail, IsNumber, IsIn, IsBoolean,
  Matches, Min, ValidateNested,
} from 'class-validator';
import { Type } from 'class-transformer';

export class CustomerDto {
  @IsString()
  @IsIn(['DNI'])                          // Solo se acepta DNI como tipo de documento
  documentType: string;

  @IsString()
  @Matches(/^\d{8}$/, { message: 'documentNumber must be exactly 8 numeric digits' })
  documentNumber: string;                 // Exactamente 8 dígitos numéricos

  @IsString()
  fullName: string;

  @IsNumber()
  @Min(18)                                // Mayoría de edad requerida
  age: number;

  @IsEmail()
  email: string;
}

export class ProductDto {
  @IsString()
  @IsIn(['VISA'])                         // Solo se acepta VISA según el spec
  type: string;

  @IsString()
  @IsIn(['PEN', 'USD'])                   // Solo soles peruanos o dólares
  currency: string;
}

export class IssueCardDto {
  @ValidateNested()
  @Type(() => CustomerDto)               // Activa la validación anidada en customer
  customer: CustomerDto;

  @ValidateNested()
  @Type(() => ProductDto)               // Activa la validación anidada en product
  product: ProductDto;

  @IsBoolean()
  forceError: boolean;                   // Flag para forzar fallo en pruebas del processor
}
```

- [ ] **Step 3: Crear `card.events.ts`**

Crear `libs/shared/src/events/card.events.ts`:

```typescript
// Constantes de los tópicos Kafka usados en el sistema
export const TOPICS = {
  CARD_REQUESTED: 'io.card.requested.v1',   // Solicitud de tarjeta pendiente
  CARD_ISSUED:    'io.cards.issued.v1',      // Resultado de emisión (APPROVED o REJECTED)
  CARD_DLQ:       'io.card.requested.v1.dlq', // Dead Letter Queue tras agotar reintentos
} as const;

// Datos del payload del evento de tarjeta
export interface CardEventData {
  requestId: string;
  customer: {
    documentType: string;
    documentNumber: string;
    fullName: string;
    age: number;
    email: string;
  };
  product: { type: string; currency: string };
  status: string;
  forceError: boolean;
  error?: { message: string; code: string }; // Solo presente si el evento es de error
}

// Envelope CloudEvents: estructura estándar para todos los eventos del sistema
export interface CardEvent<T = CardEventData> {
  id: number;       // Autoincremental por evento en la ejecución
  source: string;   // UUID del requestId — identifica el flujo completo
  type: string;     // Nombre del tópico (ej: 'io.card.requested.v1')
  data: T;
}
```

- [ ] **Step 4: Crear `card.entity.ts`**

Crear `libs/shared/src/entities/card.entity.ts`:

```typescript
// Representa la forma exacta del item almacenado en DynamoDB tabla 'io-cards'
export interface CardEntity {
  PK: string;                   // CUSTOMER#<DNI> — partition key única por cliente
  requestId: string;            // UUID del flujo — sirve para trazabilidad en logs y Kafka
  status: 'PENDING' | 'APPROVED' | 'REJECTED';
  hasCard: boolean;             // true solo si la tarjeta fue APPROVED — bloqueo rápido
  isEvaluated: boolean;         // true cuando el processor ya procesó la solicitud
  lastEvaluationDate?: string;  // ISO 8601 — fecha de la última evaluación del motor
  nextEvaluationDate?: number;  // Unix timestamp — TTL DynamoDB (now + 30d si REJECTED)
  cardDetails?: {
    pan: string;      // Número de tarjeta de 16 dígitos
    cvv: string;      // Código de seguridad de 3 dígitos
    expDate: string;  // Fecha de vencimiento formato MM/YY
  };
}
```

- [ ] **Step 5: Actualizar barrel export `index.ts`**

Sobreescribir `libs/shared/src/index.ts`:

```typescript
// Barrel export: punto único de entrada para todos los contratos de la librería shared
export { IssueCardDto, CustomerDto, ProductDto } from './dto/issue-card.dto';
export { TOPICS, CardEventData, CardEvent } from './events/card.events';
export { CardEntity } from './entities/card.entity';
```

- [ ] **Step 6: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add libs/shared/src/    # Agrega todos los contratos nuevos de la librería shared
git commit -m "feat(shared): add IssueCardDto, CardEvent, CardEntity contracts"
```

---

## Task 2: DynamoModule — cliente DynamoDB para card-issuer

**Files:**
- Create: `apps/card-issuer/src/dynamo/dynamo.module.ts`
- Create: `apps/card-issuer/src/dynamo/dynamo.service.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del módulo DynamoDB dentro de card-issuer
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-issuer\src\dynamo"
```

- [ ] **Step 2: Crear `dynamo.service.ts`**

Crear `apps/card-issuer/src/dynamo/dynamo.service.ts`:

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
    // Inicializa el cliente DynamoDB usando variables de entorno del ConfigModule
    const rawClient = new DynamoDBClient({
      region:   this.config.get<string>('DYNAMO_REGION', 'us-east-1'),
      endpoint: this.config.get<string>('DYNAMO_ENDPOINT'),  // http://localhost:8000 en local
      credentials: {
        accessKeyId:     this.config.get<string>('DYNAMO_ACCESS_KEY_ID', 'local'),
        secretAccessKey: this.config.get<string>('DYNAMO_SECRET_ACCESS_KEY', 'local'),
      },
    });
    // DocumentClient convierte tipos DynamoDB (S, N, BOOL) a JS nativos automáticamente
    this.client    = DynamoDBDocumentClient.from(rawClient);
    this.tableName = this.config.get<string>('DYNAMO_TABLE_NAME', 'io-cards');
    this.logger.log(`DynamoDB conectado a ${this.config.get('DYNAMO_ENDPOINT') ?? 'AWS'}`);
  }

  // Busca un item por su Partition Key y retorna null si no existe
  async getByPk(pk: string): Promise<CardEntity | null> {
    const result = await this.client.send(
      new GetCommand({ TableName: this.tableName, Key: { PK: pk } }),
    );
    return (result.Item as CardEntity) ?? null;
  }

  // Inserta o sobreescribe un item completo en la tabla (PutItem = upsert)
  async put(item: Partial<CardEntity> & { PK: string }): Promise<void> {
    await this.client.send(
      new PutCommand({ TableName: this.tableName, Item: item }),
    );
  }
}
```

- [ ] **Step 3: Crear `dynamo.module.ts`**

Crear `apps/card-issuer/src/dynamo/dynamo.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { DynamoService } from './dynamo.service';

@Module({
  providers: [DynamoService],
  exports:   [DynamoService],   // Lo exporta para que CardsModule pueda inyectarlo
})
export class DynamoModule {}
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-issuer/src/dynamo/    # Agrega DynamoService y DynamoModule
git commit -m "feat(card-issuer): add DynamoModule with getByPk and put operations"
```

---

## Task 3: KafkaModule — producer KafkaJS para card-issuer

**Files:**
- Create: `apps/card-issuer/src/kafka/kafka.module.ts`
- Create: `apps/card-issuer/src/kafka/kafka.producer.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del módulo Kafka dentro de card-issuer
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-issuer\src\kafka"
```

- [ ] **Step 2: Crear `kafka.producer.ts`**

Crear `apps/card-issuer/src/kafka/kafka.producer.ts`:

```typescript
import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Producer } from 'kafkajs';
import { CardEvent } from '@shared';

@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaProducerService.name);
  private producer: Producer;
  private eventCounter = 0;   // Autoincremental por ejecución del proceso (no persiste)

  constructor(private readonly config: ConfigService) {}

  async onModuleInit() {
    // Conecta el producer al arrancar el módulo (lifecycle hook de NestJS)
    const kafka = new Kafka({
      clientId: 'card-issuer',
      brokers:  [this.config.get<string>('KAFKA_BROKER', 'localhost:9094')],
    });
    this.producer = kafka.producer();
    await this.producer.connect();
    this.logger.log('Kafka producer conectado');
  }

  async onModuleDestroy() {
    // Desconecta limpiamente al apagar la app (evita mensajes perdidos)
    await this.producer.disconnect();
  }

  // Publica un evento con envelope CloudEvents al tópico indicado
  async publish<T>(
    topic: string,
    event: { source: string; type: string; data: T },
  ): Promise<CardEvent<T>> {
    this.eventCounter++;
    const cloudEvent: CardEvent<T> = {
      id:     this.eventCounter,   // Identificador incremental del evento en esta ejecución
      source: event.source,        // UUID del requestId — traza el flujo completo
      type:   event.type,          // Nombre del tópico del evento
      data:   event.data,
    };
    await this.producer.send({
      topic,
      messages: [
        {
          key:   event.source,                    // Key = requestId para particionado consistente
          value: JSON.stringify(cloudEvent),
        },
      ],
    });
    this.logger.log({
      msg:     'event_published',
      topic,
      eventId: this.eventCounter,
      source:  event.source,
    });
    return cloudEvent;
  }
}
```

- [ ] **Step 3: Crear `kafka.module.ts`**

Crear `apps/card-issuer/src/kafka/kafka.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { KafkaProducerService } from './kafka.producer';

@Module({
  providers: [KafkaProducerService],
  exports:   [KafkaProducerService],   // Lo exporta para que CardsModule pueda inyectarlo
})
export class KafkaModule {}
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-issuer/src/kafka/    # Agrega KafkaProducerService y KafkaModule
git commit -m "feat(card-issuer): add KafkaModule with CloudEvent producer"
```

---

## Task 4: CardsService — TDD (tests primero, implementación después)

**Files:**
- Create: `apps/card-issuer/src/cards/cards.service.spec.ts`
- Create: `apps/card-issuer/src/cards/cards.service.ts`

- [ ] **Step 1: Crear carpeta**

```powershell
# Crea el directorio del módulo de tarjetas dentro de card-issuer
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-issuer\src\cards"
```

- [ ] **Step 2: Escribir los tests ANTES de implementar**

Crear `apps/card-issuer/src/cards/cards.service.spec.ts`:

```typescript
import { Test } from '@nestjs/testing';
import { ConflictException, ForbiddenException } from '@nestjs/common';
import { CardsService } from './cards.service';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto } from '@shared';

// Mocks: reemplazan DynamoService y KafkaProducerService con funciones controladas
const mockDynamo = { getByPk: jest.fn(), put: jest.fn() };
const mockKafka  = { publish: jest.fn() };

// DTO válido reutilizado en todos los tests
const validDto: IssueCardDto = {
  customer: {
    documentType:   'DNI',
    documentNumber: '12345678',
    fullName:       'Juan Perez',
    age:            25,
    email:          'juan@test.com',
  },
  product:    { type: 'VISA', currency: 'PEN' },
  forceError: false,
} as IssueCardDto;

describe('CardsService', () => {
  let service: CardsService;

  beforeEach(async () => {
    const module = await Test.createTestingModule({
      providers: [
        CardsService,
        { provide: DynamoService,        useValue: mockDynamo },
        { provide: KafkaProducerService, useValue: mockKafka  },
      ],
    }).compile();
    service = module.get(CardsService);
    jest.clearAllMocks();   // Limpia el historial de llamadas entre tests
  });

  describe('issueCard — camino feliz', () => {
    it('retorna requestId y status PENDING cuando el cliente no tiene tarjeta', async () => {
      // Arrange: DynamoDB no encuentra registro previo para este cliente
      mockDynamo.getByPk.mockResolvedValue(null);
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      // Act
      const result = await service.issueCard(validDto);

      // Assert: respuesta correcta
      expect(result.status).toBe('PENDING');
      expect(result.requestId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i);

      // Assert: guarda en DynamoDB con PK correcto y estado PENDING
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({
          PK:          'CUSTOMER#12345678',
          status:      'PENDING',
          hasCard:     false,
          isEvaluated: false,
        }),
      );

      // Assert: publica al tópico correcto con el tipo correcto
      expect(mockKafka.publish).toHaveBeenCalledWith(
        'io.card.requested.v1',
        expect.objectContaining({ type: 'io.card.requested.v1' }),
      );
    });

    it('permite re-solicitud cuando el cooldown ya expiró', async () => {
      // Arrange: cliente tenía rechazo pero nextEvaluationDate ya pasó (hace 1 día)
      const expiredTs = Math.floor(Date.now() / 1000) - 86400;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: expiredTs,
      });
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      const result = await service.issueCard(validDto);
      expect(result.status).toBe('PENDING');
    });
  });

  describe('issueCard — bloqueos de negocio', () => {
    it('lanza ConflictException 409 cuando el cliente ya tiene tarjeta activa', async () => {
      // Arrange: cliente tiene hasCard = true (tarjeta APPROVED)
      mockDynamo.getByPk.mockResolvedValue({ hasCard: true });

      // Act & Assert: debe lanzar ConflictException sin tocar DynamoDB ni Kafka
      await expect(service.issueCard(validDto)).rejects.toThrow(ConflictException);
      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });

    it('lanza ForbiddenException 403 cuando el cliente está en período de espera', async () => {
      // Arrange: cliente fue rechazado y nextEvaluationDate está en el futuro (15 días)
      const futureTs = Math.floor(Date.now() / 1000) + 86400 * 15;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: futureTs,
      });

      await expect(service.issueCard(validDto)).rejects.toThrow(ForbiddenException);
      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });

    it('el mensaje de ForbiddenException incluye los días restantes', async () => {
      const futureTs = Math.floor(Date.now() / 1000) + 86400 * 10; // 10 días
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: futureTs,
      });

      try {
        await service.issueCard(validDto);
        fail('Debería haber lanzado ForbiddenException');
      } catch (e) {
        expect(e.message).toContain('días');   // Verifica que el mensaje menciona los días
      }
    });
  });
});
```

- [ ] **Step 3: Ejecutar los tests y verificar que FALLAN (sin implementación aún)**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Corre solo los tests del archivo spec de cards (--testPathPattern filtra por ruta)
npx jest apps/card-issuer/src/cards/cards.service.spec.ts --no-coverage 2>&1
```

Expected: error `Cannot find module './cards.service'` — confirma que el test existe pero la implementación no.

- [ ] **Step 4: Implementar `cards.service.ts`**

Crear `apps/card-issuer/src/cards/cards.service.ts`:

```typescript
import { Injectable, Logger, ConflictException, ForbiddenException } from '@nestjs/common';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto, TOPICS, CardEventData } from '@shared';
import { v4 as uuidv4 } from 'uuid';

@Injectable()
export class CardsService {
  private readonly logger = new Logger(CardsService.name);

  constructor(
    private readonly dynamo: DynamoService,
    private readonly kafka:  KafkaProducerService,
  ) {}

  async issueCard(dto: IssueCardDto): Promise<{ requestId: string; status: string }> {
    const pk        = `CUSTOMER#${dto.customer.documentNumber}`; // Clave única del cliente
    const requestId = uuidv4();                                  // ID del flujo completo

    // 1. Verificar si el cliente ya tiene tarjeta activa
    const existing = await this.dynamo.getByPk(pk);

    if (existing?.hasCard) {
      this.logger.warn({ msg: 'card_blocked', pk, requestId });
      throw new ConflictException('Ya tienes una tarjeta activa');
    }

    // 2. Verificar si el cliente está en período de cooldown (rechazado recientemente)
    const nowSec = Math.floor(Date.now() / 1000);   // Timestamp Unix en segundos (= TTL DynamoDB)
    if (existing?.isEvaluated && existing?.nextEvaluationDate > nowSec) {
      const daysLeft = Math.ceil((existing.nextEvaluationDate - nowSec) / 86400);
      this.logger.warn({ msg: 'card_cooldown', pk, requestId, daysLeft });
      throw new ForbiddenException(
        `Aún no calificas, inténtalo de nuevo en ${daysLeft} días`,
      );
    }

    // 3. Guardar registro PENDING (PutItem sobreescribe si ya existe con cooldown expirado)
    await this.dynamo.put({
      PK:          pk,
      requestId,
      status:      'PENDING',
      hasCard:     false,
      isEvaluated: false,
    });

    // 4. Publicar evento a Kafka con envelope CloudEvents
    const eventData: CardEventData = {
      requestId,
      customer:   dto.customer,
      product:    dto.product,
      status:     'PENDING',
      forceError: dto.forceError,
    };

    await this.kafka.publish<CardEventData>(TOPICS.CARD_REQUESTED, {
      source: requestId,               // El requestId identifica el flujo en todos los eventos
      type:   TOPICS.CARD_REQUESTED,
      data:   eventData,
    });

    this.logger.log({ msg: 'card_requested', pk, requestId });
    return { requestId, status: 'PENDING' };
  }
}
```

- [ ] **Step 5: Ejecutar los tests y verificar que PASAN**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Corre los tests de cards.service con verbose para ver cada test
npx jest apps/card-issuer/src/cards/cards.service.spec.ts --no-coverage --verbose 2>&1
```

Expected:
```
PASS  apps/card-issuer/src/cards/cards.service.spec.ts
  CardsService
    issueCard — camino feliz
      ✓ retorna requestId y status PENDING cuando el cliente no tiene tarjeta
      ✓ permite re-solicitud cuando el cooldown ya expiró
    issueCard — bloqueos de negocio
      ✓ lanza ConflictException 409 cuando el cliente ya tiene tarjeta activa
      ✓ lanza ForbiddenException 403 cuando el cliente está en período de espera
      ✓ el mensaje de ForbiddenException incluye los días restantes

Tests: 5 passed, 5 total
```

- [ ] **Step 6: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-issuer/src/cards/cards.service.spec.ts apps/card-issuer/src/cards/cards.service.ts
git commit -m "feat(card-issuer): add CardsService with TDD — check DynamoDB, put PENDING, publish Kafka"
```

---

## Task 5: CardsController + CardsModule

**Files:**
- Create: `apps/card-issuer/src/cards/cards.controller.ts`
- Create: `apps/card-issuer/src/cards/cards.module.ts`

- [ ] **Step 1: Crear `cards.controller.ts`**

Crear `apps/card-issuer/src/cards/cards.controller.ts`:

```typescript
import { Controller, Post, Body, HttpCode, HttpStatus } from '@nestjs/common';
import { CardsService } from './cards.service';
import { IssueCardDto } from '@shared';

@Controller('cards')
export class CardsController {
  constructor(private readonly cardsService: CardsService) {}

  @Post('issue')
  @HttpCode(HttpStatus.ACCEPTED)   // 202 Accepted — la tarjeta se procesa de forma asíncrona
  async issue(@Body() dto: IssueCardDto) {
    return this.cardsService.issueCard(dto);
  }
}
```

- [ ] **Step 2: Crear `cards.module.ts`**

Crear `apps/card-issuer/src/cards/cards.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { CardsController } from './cards.controller';
import { CardsService } from './cards.service';
import { DynamoModule } from '../dynamo/dynamo.module';
import { KafkaModule } from '../kafka/kafka.module';

@Module({
  imports:     [DynamoModule, KafkaModule],   // Inyecta DynamoService y KafkaProducerService
  controllers: [CardsController],
  providers:   [CardsService],
})
export class CardsModule {}
```

- [ ] **Step 3: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-issuer/src/cards/cards.controller.ts apps/card-issuer/src/cards/cards.module.ts
git commit -m "feat(card-issuer): add CardsController POST /cards/issue and CardsModule"
```

---

## Task 6: Wire app.module.ts + main.ts — eliminar archivos default

**Files:**
- Modify: `apps/card-issuer/src/app.module.ts`
- Modify: `apps/card-issuer/src/main.ts`
- Delete: `apps/card-issuer/src/app.controller.ts`
- Delete: `apps/card-issuer/src/app.service.ts`
- Delete: `apps/card-issuer/src/app.controller.spec.ts`

- [ ] **Step 1: Eliminar archivos default generados por NestJS**

```powershell
$base = "D:\CELUPLAZA\PROYECTO IO YAPE\apps\card-issuer\src"

# Elimina los archivos de ejemplo que NestJS genera por defecto (no los necesitamos)
Remove-Item "$base\app.controller.ts"      -ErrorAction SilentlyContinue  # Controller de ejemplo
Remove-Item "$base\app.service.ts"         -ErrorAction SilentlyContinue  # Service de ejemplo
Remove-Item "$base\app.controller.spec.ts" -ErrorAction SilentlyContinue  # Test del controller ejemplo
Write-Host "Archivos default eliminados"
```

- [ ] **Step 2: Reemplazar `app.module.ts`**

Sobreescribir `apps/card-issuer/src/app.module.ts`:

```typescript
import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { CardsModule } from './cards/cards.module';

@Module({
  imports: [
    // ConfigModule carga .env y expone ConfigService en toda la app
    ConfigModule.forRoot({ isGlobal: true }),

    // LoggerModule reemplaza el logger de NestJS con pino (JSON estructurado)
    LoggerModule.forRoot({
      pinoHttp: {
        transport: process.env.NODE_ENV !== 'production'
          ? { target: 'pino-pretty', options: { singleLine: true } }  // Legible en dev
          : undefined,  // JSON puro en producción (CloudWatch lo indexa)
      },
    }),

    CardsModule,    // Endpoint POST /cards/issue (CardsModule ya importa DynamoModule y KafkaModule)
  ],
})
export class AppModule {}
```

- [ ] **Step 3: Reemplazar `main.ts`**

Sobreescribir `apps/card-issuer/src/main.ts`:

```typescript
import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, {
    bufferLogs: true,   // Acumula logs hasta que el logger pino esté listo
  });

  // Reemplaza el logger default de NestJS con nestjs-pino (JSON estructurado)
  app.useLogger(app.get(Logger));

  // ValidationPipe global: valida todos los @Body() usando class-validator automáticamente
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist:            true,   // Elimina propiedades no declaradas en el DTO
      forbidNonWhitelisted: true,   // Error 400 si llegan propiedades desconocidas
      transform:            true,   // Convierte strings a number/boolean según el DTO
    }),
  );

  const port = process.env.PORT ?? 3001;
  await app.listen(port);
}

bootstrap();
```

- [ ] **Step 4: Commit**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add apps/card-issuer/src/app.module.ts apps/card-issuer/src/main.ts
git rm --cached apps/card-issuer/src/app.controller.ts apps/card-issuer/src/app.service.ts apps/card-issuer/src/app.controller.spec.ts 2>$null
git add -u   # Registra los archivos eliminados en el staging area
git commit -m "feat(card-issuer): wire AppModule with pino logger, ValidationPipe and all modules"
```

---

## Task 7: Smoke test de integración end-to-end

**Files:** sin cambios de código — verificación manual

- [ ] **Step 1: Asegurar que Docker Compose está corriendo**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
docker compose up -d    # Levanta Kafka + kafka-init + DynamoDB si no están corriendo
docker compose ps       # Verifica que kafka y dynamodb-local están healthy
```

Expected: `io-kafka` y `io-dynamodb-local` en estado `Up (healthy)`.

- [ ] **Step 2: Arrancar card-issuer en modo dev**

En una terminal PowerShell separada:

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
# Arranca card-issuer en modo watch (hot-reload al cambiar archivos)
npx nest start card-issuer --watch
```

Expected en consola:
```
[card-issuer] Kafka producer conectado
[card-issuer] DynamoDB conectado a http://localhost:8000
[Nest] Nest application successfully started +Xms
```

- [ ] **Step 3: Smoke test — cliente nuevo (debe responder 202)**

En otra terminal:

```powershell
# Envía solicitud de tarjeta para un cliente nuevo (sin registro previo en DynamoDB)
Invoke-RestMethod -Method POST -Uri "http://localhost:3001/cards/issue" `
  -ContentType "application/json" `
  -Body '{
    "customer": {
      "documentType": "DNI",
      "documentNumber": "12345678",
      "fullName": "Juan Perez",
      "age": 25,
      "email": "juan@test.com"
    },
    "product": { "type": "VISA", "currency": "PEN" },
    "forceError": false
  }' | ConvertTo-Json
```

Expected response `202`:
```json
{
  "requestId": "<uuid-v4>",
  "status": "PENDING"
}
```

- [ ] **Step 4: Smoke test — segundo intento (debe responder 409)**

```powershell
# Segunda solicitud del mismo cliente con el mismo DNI
# Como el PutItem ya guardó status PENDING (hasCard=false, isEvaluated=false),
# esta solicitud debe sobreescribir y publicar de nuevo (el bloqueo solo aplica cuando hasCard=true)
# Para probar el 409, primero hay que actualizar el registro manualmente:
docker run --rm --network io-network `
  -e AWS_ACCESS_KEY_ID=local -e AWS_SECRET_ACCESS_KEY=local -e AWS_DEFAULT_REGION=us-east-1 `
  amazon/aws-cli dynamodb update-item `
  --endpoint-url http://dynamodb-local:8000 `
  --table-name io-cards `
  --key '{"PK":{"S":"CUSTOMER#12345678"}}' `
  --update-expression "SET hasCard = :v" `
  --expression-attribute-values '{":v":{"BOOL":true}}'   # Simula tarjeta aprobada

# Ahora sí el segundo request debe devolver 409
Invoke-RestMethod -Method POST -Uri "http://localhost:3001/cards/issue" `
  -ContentType "application/json" `
  -Body '{
    "customer": {
      "documentType": "DNI",
      "documentNumber": "12345678",
      "fullName": "Juan Perez",
      "age": 25,
      "email": "juan@test.com"
    },
    "product": { "type": "VISA", "currency": "PEN" },
    "forceError": false
  }' 2>&1
```

Expected: error `409 Conflict` con mensaje `"Ya tienes una tarjeta activa"`.

- [ ] **Step 5: Smoke test — validación 400**

```powershell
# Envía payload inválido: documentNumber con letras (debe fallar validación)
Invoke-RestMethod -Method POST -Uri "http://localhost:3001/cards/issue" `
  -ContentType "application/json" `
  -Body '{
    "customer": {
      "documentType": "DNI",
      "documentNumber": "ABCD1234",
      "fullName": "Test",
      "age": 25,
      "email": "test@test.com"
    },
    "product": { "type": "VISA", "currency": "PEN" },
    "forceError": false
  }' 2>&1
```

Expected: error `400 Bad Request` con mensaje sobre `documentNumber`.

- [ ] **Step 6: Verificar evento en Kafka**

```powershell
# Consume 1 mensaje del topic principal para ver el CloudEvent publicado
docker exec io-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic io.card.requested.v1 `
  --from-beginning `
  --max-messages 1 `
  --timeout-ms 3000 2>&1
```

Expected: JSON con el envelope CloudEvents `{ id, source, type, data }`.

- [ ] **Step 7: Commit final de la fase**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git add .
git commit -m "feat(card-issuer): phase 3 complete - POST /cards/issue end-to-end operational"
```

---

## Resumen de la Fase 3

| Componente | Estado |
|------------|--------|
| `IssueCardDto` con class-validator | ✅ DNI 8 dígitos, email, age≥18, VISA, PEN/USD |
| `DynamoService` (getByPk + put) | ✅ |
| `KafkaProducerService` (CloudEvent publish) | ✅ |
| `CardsService` (lógica de negocio) | ✅ 5 unit tests pasando |
| `POST /cards/issue` | ✅ 202 / 409 / 403 / 400 |
| Logs JSON estructurados con pino | ✅ |

**Siguiente fase:** Fase 4 — card-processor: KafkaJS consumer, motor de reglas simulado, retry exponencial 1s→2s→4s, publicación a `io.cards.issued.v1` y DLQ.
