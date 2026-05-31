import { ArgumentsHost, Catch, ExceptionFilter, HttpException } from '@nestjs/common';
import { Response } from 'express';

@Catch(HttpException)
export class HttpExceptionFilter implements ExceptionFilter {
  catch(exception: HttpException, host: ArgumentsHost): void {
    const ctx    = host.switchToHttp();
    const res    = ctx.getResponse<Response>();
    const status = exception.getStatus();
    const body   = exception.getResponse() as any;

    // Nuestro service enriquece el body con { requestId, message, data }
    // Detectamos esto por la presencia del campo requestId
    if (typeof body === 'object' && 'requestId' in body) {
      res.status(status).json({
        status:    'error',
        message:   body.message,
        data:      body.data ?? null,
        requestId: body.requestId,
        code:      status,
      });
      return;
    }

    // ValidationPipe (400) y otras excepciones default de NestJS
    // body.message puede ser un array con los errores de class-validator
    const message = Array.isArray(body?.message)
      ? body.message[0]               // Primer error de validación
      : (body?.message ?? exception.message);

    res.status(status).json({
      status:    'error',
      message,
      data:      null,
      requestId: null,
      code:      status,
    });
  }
}
