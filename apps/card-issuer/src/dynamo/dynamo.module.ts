import { Module } from '@nestjs/common';
import { DynamoService } from './dynamo.service';

@Module({
  providers: [DynamoService],
  exports:   [DynamoService],   // Lo exporta para que CardsModule pueda inyectarlo
})
export class DynamoModule {}
