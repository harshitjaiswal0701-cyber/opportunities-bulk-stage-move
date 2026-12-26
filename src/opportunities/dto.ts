import { Type } from 'class-transformer';
import {
  IsIn,
  IsNumber,
  IsOptional,
  IsString,
  IsUUID,
  Min,
} from 'class-validator';

export class CreateOpportunityDto {
  @IsString()
  name: string;

  @Type(() => Number)
  @IsNumber()
  @Min(0)
  value: number;

  @IsIn(['open', 'won', 'lost', 'abandoned'])
  status: 'open' | 'won' | 'lost' | 'abandoned';

  @IsString()
  ownerId: string;

  @IsUUID()
  stageId: string;
}

export class MoveOpportunityDto {
  @IsUUID()
  toStageId: string;
}

export class ListOpportunitiesQueryDto {
  @IsOptional()
  @IsUUID()
  cursor?: string;

  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  limit?: number;
}
