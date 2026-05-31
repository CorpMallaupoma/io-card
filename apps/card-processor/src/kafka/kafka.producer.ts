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
