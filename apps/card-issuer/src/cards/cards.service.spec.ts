import { Test } from '@nestjs/testing';
import { ConflictException, ForbiddenException } from '@nestjs/common';
import { CardsService } from './cards.service';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto } from '@shared';

const mockDynamo = { getByPk: jest.fn(), put: jest.fn() };
const mockKafka  = { publish: jest.fn() };

const validDto: IssueCardDto = {
  customer: {
    documentType:   'DNI',
    documentNumber: '12345678',
    fullName:       'Juan Perez',
    age:            25,
    email:          'juan@test.com',
  },
  product:    { type: 'VISA', currency: 'PEN' },
  forceError: false,
} as IssueCardDto;

describe('CardsService', () => {
  let service: CardsService;

  beforeEach(async () => {
    const module = await Test.createTestingModule({
      providers: [
        CardsService,
        { provide: DynamoService,        useValue: mockDynamo },
        { provide: KafkaProducerService, useValue: mockKafka  },
      ],
    }).compile();
    service = module.get(CardsService);
    jest.clearAllMocks();
  });

  describe('issueCard — camino feliz', () => {
    it('retorna envelope estándar con status pending y message correcto', async () => {
      mockDynamo.getByPk.mockResolvedValue(null);
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      const result = await service.issueCard(validDto);

      // Envelope estándar
      expect(result.status).toBe('pending');
      expect(result.message).toBe('Solicitud recibida correctamente. Procesando emisión.');
      expect(result.data).toEqual({ status: 'PENDING', retryAfter: null });
      expect(result.requestId).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
      );

      // DynamoDB y Kafka llamados correctamente
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({ PK: 'CUSTOMER#12345678', status: 'PENDING' }),
      );
      expect(mockKafka.publish).toHaveBeenCalledWith(
        'io.card.requested.v1',
        expect.objectContaining({ type: 'io.card.requested.v1' }),
      );
    });

    it('permite re-solicitud cuando el cooldown ya expiró', async () => {
      const expiredTs = Math.floor(Date.now() / 1000) - 86400;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: expiredTs,
      });
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      const result = await service.issueCard(validDto);
      expect(result.status).toBe('pending');
    });
  });

  describe('issueCard — bloqueos de negocio', () => {
    it('lanza ConflictException 409 con requestId y data null', async () => {
      mockDynamo.getByPk.mockResolvedValue({ hasCard: true });

      await expect(service.issueCard(validDto)).rejects.toThrow(ConflictException);

      // Verifica que el body de la excepción incluye requestId para el filter
      try {
        await service.issueCard(validDto);
      } catch (e) {
        const body = e.getResponse();
        expect(body.requestId).toMatch(/^[0-9a-f-]{36}$/i);
        expect(body.message).toBe('Ya tienes una tarjeta activa');
        expect(body.data).toBeNull();
      }

      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });

    it('lanza ForbiddenException 403 con requestId, nextEvaluationDate y reason', async () => {
      const futureTs = Math.floor(Date.now() / 1000) + 86400 * 15;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: futureTs,
      });

      try {
        await service.issueCard(validDto);
        fail('Debería haber lanzado ForbiddenException');
      } catch (e) {
        expect(e).toBeInstanceOf(ForbiddenException);
        const body = e.getResponse();
        expect(body.requestId).toMatch(/^[0-9a-f-]{36}$/i);
        expect(body.message).toBe('No calificas para una tarjeta en este momento.');
        expect(body.data.reason).toBe('Recent_Evaluation');
        expect(body.data.nextEvaluationDate).toMatch(/^\d{4}-\d{2}-\d{2}T/); // ISO 8601
      }

      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });
  });
});
