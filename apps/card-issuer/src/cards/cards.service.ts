import { Injectable, Logger, ConflictException, ForbiddenException } from '@nestjs/common';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto, TOPICS, CardEventData } from '@shared';
import { randomUUID } from 'crypto';

export interface IssueCardResponse {
  status:    'pending';
  message:   string;
  data:      { status: 'PENDING'; retryAfter: null };
  requestId: string;
}

@Injectable()
export class CardsService {
  private readonly logger = new Logger(CardsService.name);

  constructor(
    private readonly dynamo: DynamoService,
    private readonly kafka:  KafkaProducerService,
  ) {}

  async issueCard(dto: IssueCardDto): Promise<IssueCardResponse> {
    const pk        = `CUSTOMER#${dto.customer.documentNumber}`;
    // requestId se genera al inicio para incluirlo tanto en éxito como en errores
    const requestId = randomUUID();

    // 1. Verificar si el cliente ya tiene tarjeta activa
    const existing = await this.dynamo.getByPk(pk);

    if (existing?.hasCard) {
      this.logger.warn({ msg: 'card_blocked', pk, requestId });
      // El body enriquecido es detectado por HttpExceptionFilter para formatear la respuesta
      throw new ConflictException({
        requestId,
        message: 'Ya tienes una tarjeta activa',
        data:    null,
      });
    }

    // 2. Verificar si el cliente está en período de cooldown
    const nowSec = Math.floor(Date.now() / 1000);
    if (existing?.isEvaluated && existing?.nextEvaluationDate > nowSec) {
      const nextEvalIso = new Date(existing.nextEvaluationDate * 1000).toISOString();
      this.logger.warn({ msg: 'card_cooldown', pk, requestId });
      throw new ForbiddenException({
        requestId,
        message: 'No calificas para una tarjeta en este momento.',
        data: {
          nextEvaluationDate: nextEvalIso,
          reason:             'Recent_Evaluation',
        },
      });
    }

    // 3. Guardar registro PENDING
    await this.dynamo.put({
      PK:          pk,
      requestId,
      status:      'PENDING',
      hasCard:     false,
      isEvaluated: false,
    });

    // 4. Publicar evento CloudEvents a Kafka
    const eventData: CardEventData = {
      requestId,
      customer:   dto.customer,
      product:    dto.product,
      status:     'PENDING',
      forceError: dto.forceError,
    };

    await this.kafka.publish<CardEventData>(TOPICS.CARD_REQUESTED, {
      source: requestId,
      type:   TOPICS.CARD_REQUESTED,
      data:   eventData,
    });

    this.logger.log({ msg: 'card_requested', pk, requestId });

    return {
      status:    'pending',
      message:   'Solicitud recibida correctamente. Procesando emisión.',
      data:      { status: 'PENDING', retryAfter: null },
      requestId,
    };
  }
}
