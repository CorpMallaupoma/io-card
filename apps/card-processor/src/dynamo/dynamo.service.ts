import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand } from '@aws-sdk/lib-dynamodb';
import { CardEntity } from '@shared';

@Injectable()
export class DynamoService implements OnModuleInit {
  private readonly logger = new Logger(DynamoService.name);
  private client: DynamoDBDocumentClient;
  private tableName: string;

  constructor(private readonly config: ConfigService) {}

  onModuleInit() {
    const rawClient = new DynamoDBClient({
      region:   this.config.get<string>('DYNAMO_REGION', 'us-east-1'),
      endpoint: this.config.get<string>('DYNAMO_ENDPOINT'),  // http://localhost:8000 en local
      credentials: {
        accessKeyId:     this.config.get<string>('DYNAMO_ACCESS_KEY_ID', 'local'),
        secretAccessKey: this.config.get<string>('DYNAMO_SECRET_ACCESS_KEY', 'local'),
      },
    });
    this.client    = DynamoDBDocumentClient.from(rawClient);
    this.tableName = this.config.get<string>('DYNAMO_TABLE_NAME', 'io-cards');
    this.logger.log(`DynamoDB conectado a ${this.config.get('DYNAMO_ENDPOINT') ?? 'AWS'}`);
  }

  async getByPk(pk: string): Promise<CardEntity | null> {
    const result = await this.client.send(
      new GetCommand({ TableName: this.tableName, Key: { PK: pk } }),
    );
    return (result.Item as CardEntity) ?? null;
  }

  // PutItem sobreescribe el item completo (upsert) — usado para actualizar a APPROVED
  async put(item: Partial<CardEntity> & { PK: string }): Promise<void> {
    await this.client.send(
      new PutCommand({ TableName: this.tableName, Item: item }),
    );
  }
}
