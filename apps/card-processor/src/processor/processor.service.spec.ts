import { Test } from '@nestjs/testing';
import { ProcessorService } from './processor.service';
import { DynamoService } from '../dynamo/dynamo.service';
import { KafkaProducerService } from '../kafka/kafka.producer';
import { CardEvent, CardEventData, TOPICS } from '@shared';

const mockDynamo = { put: jest.fn(), getByPk: jest.fn() };
const mockKafka  = { publish: jest.fn() };

// Evento base reutilizado en todos los tests
const baseEvent: CardEvent<CardEventData> = {
  id:     1,
  source: 'test-uuid-001',
  type:   TOPICS.CARD_REQUESTED,
  data: {
    requestId:  'test-uuid-001',
    customer:   { documentType: 'DNI', documentNumber: '12345678', fullName: 'Test', age: 25, email: 'test@test.com' },
    product:    { type: 'VISA', currency: 'PEN' },
    status:     'PENDING',
    forceError: false,
  },
};

describe('ProcessorService', () => {
  let service: ProcessorService;

  beforeEach(async () => {
    const module = await Test.createTestingModule({
      providers: [
        ProcessorService,
        { provide: DynamoService,        useValue: mockDynamo },
        { provide: KafkaProducerService, useValue: mockKafka  },
      ],
    }).compile();
    service = module.get(ProcessorService);
    jest.clearAllMocks();

    // Mock sleep para que los tests no esperen 1s, 2s, 4s reales
    jest.spyOn(service as any, 'sleep').mockResolvedValue(undefined);
  });

  describe('handleCardRequested — camino feliz', () => {
    it('actualiza DynamoDB a APPROVED y publica a CARD_ISSUED en éxito', async () => {
      // Fuerza éxito en el motor de reglas
      jest.spyOn(service as any, 'rulesEngine').mockReturnValue(true);
      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // DynamoDB actualizado con status APPROVED y hasCard=true
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({
          PK:          'CUSTOMER#12345678',
          status:      'APPROVED',
          hasCard:     true,
          isEvaluated: true,
        }),
      );

      // Datos de tarjeta generados correctamente
      const putArg = mockDynamo.put.mock.calls[0][0];
      expect(putArg.cardDetails.pan).toMatch(/^\d{16}$/);          // 16 dígitos numéricos
      expect(putArg.cardDetails.cvv).toMatch(/^\d{3}$/);           // 3 dígitos numéricos
      expect(putArg.cardDetails.expDate).toMatch(/^\d{2}\/\d{2}$/); // MM/YY

      // Publicado al tópico correcto con source y type correctos
      expect(mockKafka.publish).toHaveBeenCalledWith(
        TOPICS.CARD_ISSUED,
        expect.objectContaining({ source: 'test-uuid-001', type: TOPICS.CARD_ISSUED }),
      );
    });
  });

  describe('handleCardRequested — retry + DLQ', () => {
    it('publica al DLQ con 4 intentos cuando forceError=true', async () => {
      // forceError=true: el motor de reglas siempre falla (sin mock adicional)
      const event = { ...baseEvent, data: { ...baseEvent.data, forceError: true } };
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(event);

      // DynamoDB nunca fue actualizado (nunca hubo éxito)
      expect(mockDynamo.put).not.toHaveBeenCalled();

      // Publicado al DLQ con razón, intentos y payload original
      expect(mockKafka.publish).toHaveBeenCalledWith(
        TOPICS.CARD_DLQ,
        expect.objectContaining({
          type: TOPICS.CARD_DLQ,
          data: expect.objectContaining({
            attempts:        4,              // 1 original + 3 reintentos
            originalPayload: event.data,
          }),
        }),
      );
    });

    it('tiene éxito en el 2do intento después de 1 fallo', async () => {
      // Primera llamada a rulesEngine falla, segunda tiene éxito
      jest.spyOn(service as any, 'rulesEngine')
        .mockReturnValueOnce(false)   // intento 1: falla
        .mockReturnValueOnce(true);   // intento 2: éxito

      mockDynamo.put.mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // Después del retry, DynamoDB se actualiza a APPROVED
      expect(mockDynamo.put).toHaveBeenCalledWith(
        expect.objectContaining({ status: 'APPROVED' }),
      );
      expect(mockKafka.publish).toHaveBeenCalledWith(TOPICS.CARD_ISSUED, expect.anything());
    });

    it('usa delays exponenciales 1s → 2s → 4s entre reintentos', async () => {
      // Siempre falla para agotar todos los reintentos
      jest.spyOn(service as any, 'rulesEngine').mockReturnValue(false);
      const sleepSpy = jest.spyOn(service as any, 'sleep').mockResolvedValue(undefined);
      mockKafka.publish.mockResolvedValue(undefined);

      await service.handleCardRequested(baseEvent);

      // Filtra solo los delays de retry (>= 1000ms), ignora la simulación de carga (200-500ms)
      const retryDelays = sleepSpy.mock.calls
        .map(([ms]) => ms as number)
        .filter(ms => ms >= 1000);

      expect(retryDelays).toEqual([1000, 2000, 4000]);  // Backoff exponencial correcto
    });
  });

  describe('generateCard', () => {
    it('genera tarjeta con PAN de 16 dígitos, CVV de 3 dígitos y expDate MM/YY', () => {
      const card = (service as any).generateCard();
      expect(card.pan).toMatch(/^\d{16}$/);
      expect(card.cvv).toMatch(/^\d{3}$/);
      expect(card.expDate).toMatch(/^\d{2}\/\d{2}$/);
    });
  });
});
