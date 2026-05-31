import { Module } from '@nestjs/common';
import { DynamoService } from './dynamo.service';

@Module({
  providers: [DynamoService],
  exports:   [DynamoService],   // Exportado para que ProcessorModule lo use
})
export class DynamoModule {}
