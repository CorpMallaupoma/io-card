import { Module } from '@nestjs/common';
import { KafkaProducerService } from './kafka.producer';

@Module({
  providers: [KafkaProducerService],
  exports:   [KafkaProducerService],   // Lo exporta para que CardsModule pueda inyectarlo
})
export class KafkaModule {}
