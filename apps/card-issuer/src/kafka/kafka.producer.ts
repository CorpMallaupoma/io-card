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
