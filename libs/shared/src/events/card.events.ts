// Constantes de los tópicos Kafka usados en el sistema
export const TOPICS = {
  CARD_REQUESTED: 'io.card.requested.v1',    // Solicitud de tarjeta pendiente
  CARD_ISSUED:    'io.cards.issued.v1',       // Resultado de emisión (APPROVED o REJECTED)
  CARD_DLQ:       'io.card.requested.v1.dlq', // Dead Letter Queue tras agotar reintentos
} as const;

// Datos del payload del evento de tarjeta
export interface CardEventData {
  requestId: string;
  customer: {
    documentType: string;
    documentNumber: string;
    fullName: string;
    age: number;
    email: string;
  };
  product: { type: string; currency: string };
  status: string;
  forceError: boolean;
  error?: { message: string; code: string }; // Solo presente si el evento es de error
}

// Envelope CloudEvents: estructura estándar para todos los eventos del sistema
export interface CardEvent<T = CardEventData> {
  id: number;       // Autoincremental por evento en la ejecución
  source: string;   // UUID del requestId — identifica el flujo completo
  type: string;     // Nombre del tópico (ej: 'io.card.requested.v1')
  data: T;
}
