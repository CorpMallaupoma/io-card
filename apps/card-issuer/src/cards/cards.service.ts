import { Injectable, Logger, ConflictException, ForbiddenException } from '@nestjs/common';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto, TOPICS, CardEventData } from '@shared';
import { randomUUID } from 'crypto';    // Node 20 nativo — evita dependencia ESM de uuid

@Injectable()
export class CardsService {
  private readonly logger = new Logger(CardsService.name);

  constructor(
    private readonly dynamo: DynamoService,
    private readonly kafka:  KafkaProducerService,
  ) {}

  async issueCard(dto: IssueCardDto): Promise<{ requestId: string; status: string }> {
    const pk        = `CUSTOMER#${dto.customer.documentNumber}`; // Clave única del cliente
    const requestId = randomUUID();                              // UUID v4 nativo Node 20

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
