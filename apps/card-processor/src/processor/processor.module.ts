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
    ProcessorService,     // Lógica de negocio: retry + generación de tarjeta + DynamoDB + Kafka publish
    KafkaConsumerService, // Consumer KafkaJS: escucha topic y delega a ProcessorService
  ],
})
export class ProcessorModule {}
