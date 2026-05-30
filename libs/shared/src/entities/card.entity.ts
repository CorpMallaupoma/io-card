// Representa la forma exacta del item almacenado en DynamoDB tabla 'io-cards'
export interface CardEntity {
  PK: string;                   // CUSTOMER#<DNI> — partition key única por cliente
  requestId: string;            // UUID del flujo — sirve para trazabilidad en logs y Kafka
  status: 'PENDING' | 'APPROVED' | 'REJECTED';
  hasCard: boolean;             // true solo si la tarjeta fue APPROVED — bloqueo rápido
  isEvaluated: boolean;         // true cuando el processor ya procesó la solicitud
  lastEvaluationDate?: string;  // ISO 8601 — fecha de la última evaluación del motor
  nextEvaluationDate?: number;  // Unix timestamp — TTL DynamoDB (now + 30d si REJECTED)
  cardDetails?: {
    pan: string;      // Número de tarjeta de 16 dígitos
    cvv: string;      // Código de seguridad de 3 dígitos
    expDate: string;  // Fecha de vencimiento formato MM/YY
  };
}
