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
      // Consumer group: todas las instancias del processor comparten trabajo (particionado)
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
        if (!raw) return;   // Mensaje vacío — ignorar silenciosamente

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
