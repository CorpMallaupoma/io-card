import { NestFactory } from '@nestjs/core';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, {
    bufferLogs: true,   // Acumula logs hasta que pino esté listo
  });

  // Logger pino reemplaza el logger default de NestJS
  app.useLogger(app.get(Logger));

  // app.init() sin app.listen(): card-processor NO expone HTTP
  // Es un consumer puro — su punto de entrada es el Kafka consumer
  await app.init();
}

bootstrap();
