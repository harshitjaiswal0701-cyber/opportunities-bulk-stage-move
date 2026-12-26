import {
  Body,
  Controller,
  Get,
  Param,
  ParseUUIDPipe,
  Post,
  Query,
  UseGuards,
} from '@nestjs/common';
import { WorkspaceGuard, WorkspaceId } from '../common/workspace';
import {
  CreateOpportunityDto,
  ListOpportunitiesQueryDto,
  MoveOpportunityDto,
} from './dto';
import { OpportunitiesService } from './opportunities.service';

@Controller()
@UseGuards(WorkspaceGuard)
export class OpportunitiesController {
  constructor(private readonly opportunities: OpportunitiesService) {}

  @Post('opportunities')
  create(
    @WorkspaceId() workspaceId: string,
    @Body() dto: CreateOpportunityDto,
  ) {
    return this.opportunities.create(workspaceId, dto);
  }

  @Post('opportunities/:id/move')
  move(
    @WorkspaceId() workspaceId: string,
    @Param('id', ParseUUIDPipe) id: string,
    @Body() dto: MoveOpportunityDto,
  ) {
    return this.opportunities.move(workspaceId, id, dto.toStageId);
  }

  @Get('stages/:stageId/opportunities')
  list(
    @WorkspaceId() workspaceId: string,
    @Param('stageId', ParseUUIDPipe) stageId: string,
    @Query() query: ListOpportunitiesQueryDto,
  ) {
    return this.opportunities.listByStage(
      workspaceId,
      stageId,
      query.cursor,
      query.limit,
    );
  }
}
