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
