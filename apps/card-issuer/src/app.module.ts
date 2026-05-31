import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { CardsModule } from './cards/cards.module';

@Module({
  imports: [
    // ConfigModule carga .env y expone ConfigService globalmente en toda la app
    ConfigModule.forRoot({ isGlobal: true }),

    // LoggerModule reemplaza el logger de NestJS con pino (JSON estructurado)
    LoggerModule.forRoot({
      pinoHttp: {
        transport: process.env.NODE_ENV !== 'production'
          ? { target: 'pino-pretty', options: { singleLine: true } }  // Legible en dev
          : undefined,  // JSON puro en producción (CloudWatch lo indexa correctamente)
      },
    }),

    // CardsModule ya importa DynamoModule y KafkaModule internamente
    CardsModule,
  ],
})
export class AppModule {}
