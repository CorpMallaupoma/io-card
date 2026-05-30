import {
  IsString, IsEmail, IsNumber, IsIn, IsBoolean,
  Matches, Min, ValidateNested,
} from 'class-validator';
import { Type } from 'class-transformer';

export class CustomerDto {
  @IsString()
  @IsIn(['DNI'])                          // Solo se acepta DNI como tipo de documento
  documentType: string;

  @IsString()
  @Matches(/^\d{8}$/, { message: 'documentNumber must be exactly 8 numeric digits' })
  documentNumber: string;                 // Exactamente 8 dígitos numéricos

  @IsString()
  fullName: string;

  @IsNumber()
  @Min(18)                                // Mayoría de edad requerida
  age: number;

  @IsEmail()
  email: string;
}

export class ProductDto {
  @IsString()
  @IsIn(['VISA'])                         // Solo se acepta VISA según el spec
  type: string;

  @IsString()
  @IsIn(['PEN', 'USD'])                   // Solo soles peruanos o dólares
  currency: string;
}

export class IssueCardDto {
  @ValidateNested()
  @Type(() => CustomerDto)               // Activa la validación anidada en customer
  customer: CustomerDto;

  @ValidateNested()
  @Type(() => ProductDto)               // Activa la validación anidada en product
  product: ProductDto;

  @IsBoolean()
  forceError: boolean;                   // Flag para forzar fallo en pruebas del processor
}
