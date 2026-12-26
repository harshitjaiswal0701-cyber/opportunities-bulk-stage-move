import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { createValidationPipe } from './common/validation';
import { config } from './config';
import { migrate } from './db/migrate';
import { seedSmallIfEmpty } from './db/seed';

async function bootstrap() {
  await migrate();
  if ((process.env.SEED_SMALL ?? 'false') === 'true') {
    await seedSmallIfEmpty();
  }

  const app = await NestFactory.create(AppModule);
  app.useGlobalPipes(createValidationPipe());
  await app.listen(config.port);
}

bootstrap().catch((error) => {
  console.error(error);
  process.exit(1);
});
