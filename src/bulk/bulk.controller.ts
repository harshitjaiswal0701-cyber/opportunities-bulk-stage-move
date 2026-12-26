import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  Param,
  ParseUUIDPipe,
  Post,
  UseGuards,
} from '@nestjs/common';
import { WorkspaceGuard, WorkspaceId } from '../common/workspace';
import { BulkService } from './bulk.service';
import { CreateBulkMoveDto } from './dto';

@Controller('bulk-stage-moves')
@UseGuards(WorkspaceGuard)
export class BulkController {
  constructor(private readonly bulk: BulkService) {}

  @Post()
  @HttpCode(202)
  create(
    @WorkspaceId() workspaceId: string,
    @Headers('idempotency-key') idempotencyKey: string,
    @Body() dto: CreateBulkMoveDto,
  ) {
    return this.bulk.createJob(workspaceId, idempotencyKey, dto);
  }

  @Get(':jobId')
  get(
    @WorkspaceId() workspaceId: string,
    @Param('jobId', ParseUUIDPipe) jobId: string,
  ) {
    return this.bulk.getJob(workspaceId, jobId);
  }
}
