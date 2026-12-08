/*
 * Copyright 2026 BoxLite AI
 * SPDX-License-Identifier: AGPL-3.0
 */
import { BadRequestException, CanActivate, ExecutionContext, Injectable } from '@nestjs/common'
import type { Request } from 'express'

/** Reject unsupported headers before idempotency replay can return a stored response. */
@Injectable()
export class OutboundRevisionHeaderGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const { headers } = context.switchToHttp().getRequest<Request>()
    if (headers['if-match'] !== undefined || headers['x-boxlite-outbound-revision'] !== undefined) {
      throw new BadRequestException('Cloud outbound replacement does not accept revision headers')
    }
    return true
  }
}
