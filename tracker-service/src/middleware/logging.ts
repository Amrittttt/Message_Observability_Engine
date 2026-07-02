import { Request, Response, NextFunction } from 'express';
import { StructuredLogger } from '@moe/shared';

export function requestLoggingMiddleware(logger: StructuredLogger) {
  return (req: Request, res: Response, next: NextFunction): void => {
    const start = Date.now();

    res.on('finish', () => {
      const duration = Date.now() - start;
      const level = res.statusCode >= 500 ? 'error' : res.statusCode >= 400 ? 'warn' : 'info';

      logger[level === 'error' ? 'error' : level === 'warn' ? 'warn' : 'info'](
        `${req.method} ${req.path} ${res.statusCode}`,
        {
          method: req.method,
          path: req.path,
          status_code: res.statusCode,
          duration_ms: duration,
          user_agent: req.get('user-agent'),
        }
      );
    });

    next();
  };
}

export function errorHandlerMiddleware(logger: StructuredLogger) {
  return (err: Error & { statusCode?: number }, _req: Request, res: Response, _next: NextFunction): void => {
    const statusCode = err.statusCode ?? 500;
    logger.error('Request error', { status_code: statusCode }, err);
    res.status(statusCode).json({
      error: err.message,
      ...(process.env.NODE_ENV === 'development' && { stack: err.stack }),
    });
  };
}
