import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { ProcessorModule } from './processor/processor.module';

@Module({
  imports: [
    // ConfigModule carga .env y expone ConfigService globalmente
    ConfigModule.forRoot({ isGlobal: true }),

    // Logger pino: JSON estructurado en producción, legible en dev
    LoggerModule.forRoot({
      pinoHttp: {
        transport: process.env.NODE_ENV !== 'production'
          ? { target: 'pino-pretty', options: { singleLine: true } }
          : undefined,
      },
    }),

    // ProcessorModule orquesta consumer, producer y lógica de negocio
    ProcessorModule,
  ],
})
export class AppModule {}
