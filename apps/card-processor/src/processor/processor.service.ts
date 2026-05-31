import { Injectable, Logger } from '@nestjs/common';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { CardEvent, CardEventData, TOPICS } from '@shared';

const MAX_RETRIES  = 3;
const RETRY_DELAYS = [1000, 2000, 4000] as const;  // Backoff exponencial: 1s, 2s, 4s

@Injectable()
export class ProcessorService {
  private readonly logger = new Logger(ProcessorService.name);

  constructor(
    private readonly dynamo:   DynamoService,
    private readonly producer: KafkaProducerService,
  ) {}

  async handleCardRequested(event: CardEvent<CardEventData>): Promise<void> {
    const { data }              = event;
    const { requestId, customer } = data;
    const pk                    = `CUSTOMER#${customer.documentNumber}`;
    let lastError: Error;

    // Loop: 1 intento original + MAX_RETRIES reintentos = MAX_RETRIES+1 intentos en total
    for (let attempt = 1; attempt <= MAX_RETRIES + 1; attempt++) {
      try {
        this.logger.log({ msg: 'emit_attempt', attempt, requestId, pk });

        // Simula latencia de servicio externo (200-500ms)
        await this.sleep(this.randomBetween(200, 500));

        // Motor de reglas: 70% éxito aleatorio o forceError para testing del DLQ
        if (!this.rulesEngine(data.forceError)) {
          throw new Error('Simulated rules engine failure');
        }

        // Genera los datos de la tarjeta bancaria
        const cardDetails = this.generateCard();

        // Actualiza DynamoDB con estado APPROVED y datos de la tarjeta
        await this.dynamo.put({
          PK:                 pk,
          requestId,
          status:             'APPROVED',
          hasCard:            true,    // Bloquea futuras solicitudes en card-issuer
          isEvaluated:        true,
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

        // Si aún quedan reintentos, esperar el delay exponencial correspondiente
        if (attempt <= MAX_RETRIES) {
          const delay = RETRY_DELAYS[attempt - 1];  // 1s → 2s → 4s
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
        attempts:        MAX_RETRIES + 1,   // 4 intentos totales (1 original + 3 retries)
        originalPayload: data,              // Payload original para reprocesamiento manual
      } as any,
    });
  }

  // Motor de reglas simulado: 70% éxito, forceError=true siempre falla (para pruebas DLQ)
  protected rulesEngine(forceError: boolean): boolean {
    if (forceError) return false;
    return Math.random() < 0.7;
  }

  // Genera los datos de la tarjeta bancaria con formatos estándar
  protected generateCard(): { pan: string; cvv: string; expDate: string } {
    const pad     = (n: number, len: number) => String(n).padStart(len, '0');
    const pan     = Array.from({ length: 16 }, () => Math.floor(Math.random() * 10)).join('');
    const cvv     = Array.from({ length: 3  }, () => Math.floor(Math.random() * 10)).join('');
    const now     = new Date();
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
