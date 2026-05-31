import { Test } from '@nestjs/testing';
import { ConflictException, ForbiddenException } from '@nestjs/common';
import { CardsService } from './cards.service';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { IssueCardDto } from '@shared';

// Mocks: reemplazan DynamoService y KafkaProducerService con funciones controladas
const mockDynamo = { getByPk: jest.fn(), put: jest.fn() };
const mockKafka  = { publish: jest.fn() };

// DTO válido reutilizado en todos los tests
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
    jest.clearAllMocks();   // Limpia el historial de llamadas entre tests
  });

  describe('issueCard — camino feliz', () => {
    it('retorna requestId y status PENDING cuando el cliente no tiene tarjeta', async () => {
      // Arrange: DynamoDB no encuentra registro previo para este cliente
      mockDynamo.getByPk.mockResolvedValue(null);
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      // Act
      const result = await service.issueCard(validDto);

      // Assert: respuesta correcta
      expect(result.status).toBe('PENDING');
      expect(result.requestId).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
      );

      // Assert: guarda en DynamoDB con PK correcto y estado PENDING
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({
          PK:          'CUSTOMER#12345678',
          status:      'PENDING',
          hasCard:     false,
          isEvaluated: false,
        }),
      );

      // Assert: publica al tópico correcto con el tipo correcto
      expect(mockKafka.publish).toHaveBeenCalledWith(
        'io.card.requested.v1',
        expect.objectContaining({ type: 'io.card.requested.v1' }),
      );
    });

    it('permite re-solicitud cuando el cooldown ya expiró', async () => {
      // Arrange: cliente tenía rechazo pero nextEvaluationDate ya pasó (hace 1 día)
      const expiredTs = Math.floor(Date.now() / 1000) - 86400;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: expiredTs,
      });
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      const result = await service.issueCard(validDto);
      expect(result.status).toBe('PENDING');
    });
  });

  describe('issueCard — bloqueos de negocio', () => {
    it('lanza ConflictException 409 cuando el cliente ya tiene tarjeta activa', async () => {
      // Arrange: cliente tiene hasCard = true (tarjeta APPROVED)
      mockDynamo.getByPk.mockResolvedValue({ hasCard: true });

      // Act & Assert: debe lanzar ConflictException sin tocar DynamoDB ni Kafka
      await expect(service.issueCard(validDto)).rejects.toThrow(ConflictException);
      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });

    it('lanza ForbiddenException 403 cuando el cliente está en período de espera', async () => {
      // Arrange: cliente fue rechazado y nextEvaluationDate está en el futuro (15 días)
      const futureTs = Math.floor(Date.now() / 1000) + 86400 * 15;
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: futureTs,
      });

      await expect(service.issueCard(validDto)).rejects.toThrow(ForbiddenException);
      expect(mockDynamo.put).not.toHaveBeenCalled();
      expect(mockKafka.publish).not.toHaveBeenCalled();
    });

    it('el mensaje de ForbiddenException incluye los días restantes', async () => {
      const futureTs = Math.floor(Date.now() / 1000) + 86400 * 10; // 10 días
      mockDynamo.getByPk.mockResolvedValue({
        hasCard: false, isEvaluated: true, nextEvaluationDate: futureTs,
      });

      try {
        await service.issueCard(validDto);
        fail('Debería haber lanzado ForbiddenException');
      } catch (e) {
        expect(e.message).toContain('días');
      }
    });
  });
});
