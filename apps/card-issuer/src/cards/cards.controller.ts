import { Controller, Post, Body, HttpCode, HttpStatus } from '@nestjs/common';
import { CardsService } from './cards.service';
import { IssueCardDto } from '@shared';

@Controller('cards')
export class CardsController {
  constructor(private readonly cardsService: CardsService) {}

  @Post('issue')
  @HttpCode(HttpStatus.ACCEPTED)   // 202 Accepted — la tarjeta se procesa de forma asíncrona
  async issue(@Body() dto: IssueCardDto) {
    return this.cardsService.issueCard(dto);
  }
}
