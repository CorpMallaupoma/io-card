import { Module } from '@nestjs/common';
import { KafkaProducerService } from './kafka.producer';

@Module({
  providers: [KafkaProducerService],
  exports:   [KafkaProducerService],   // Exportado para que ProcessorModule lo inyecte
})
export class KafkaModule {}
