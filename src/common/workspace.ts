import {
  BadRequestException,
  CanActivate,
  ExecutionContext,
  Injectable,
  createParamDecorator,
} from '@nestjs/common';

const UUID_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

@Injectable()
export class WorkspaceGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const req = context.switchToHttp().getRequest();
    const workspaceId = String(req.header('x-workspace-id') ?? '').trim();
    if (!workspaceId || !UUID_RE.test(workspaceId)) {
      throw new BadRequestException('X-Workspace-Id must be a UUID');
    }
    req.workspaceId = workspaceId;
    return true;
  }
}

export const WorkspaceId = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): string => {
    return ctx.switchToHttp().getRequest().workspaceId;
  },
);
