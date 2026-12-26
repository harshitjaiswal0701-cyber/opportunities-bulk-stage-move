import { Module } from '@nestjs/common';
import { BulkController } from './bulk/bulk.controller';
import { BulkService } from './bulk/bulk.service';
import { BulkWorker } from './bulk/bulk.worker';
import { OpportunitiesController } from './opportunities/opportunities.controller';
import { OpportunitiesService } from './opportunities/opportunities.service';
import { HealthController } from './health.controller';

@Module({
  controllers: [HealthController, OpportunitiesController, BulkController],
  providers: [OpportunitiesService, BulkService, BulkWorker],
})
export class AppModule {}
