import { NestFactory } from '@nestjs/core';
import { ValidationPipe } from '@nestjs/common';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, {
    bufferLogs: true,   // Acumula logs hasta que el logger pino esté listo
  });

  // Reemplaza el logger default de NestJS con nestjs-pino (JSON estructurado)
  app.useLogger(app.get(Logger));

  // ValidationPipe global: valida todos los @Body() usando class-validator automáticamente
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist:            true,   // Elimina propiedades no declaradas en el DTO
      forbidNonWhitelisted: true,   // Error 400 si llegan propiedades desconocidas
      transform:            true,   // Convierte strings a number/boolean según el DTO
    }),
  );

  const port = process.env.PORT ?? 3001;
  await app.listen(port);
}

bootstrap();
