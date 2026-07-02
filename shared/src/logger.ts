export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface LogContext {
  conversation_id?: string;
  message_id?: string;
  chunk_id?: string;
  trace_id?: string;
  [key: string]: unknown;
}

/**
 * Structured JSON logger for pipeline services.
 * Emits one JSON object per line for log aggregation (ELK, Loki, etc.).
 */
export class StructuredLogger {
  constructor(
    private readonly service: string,
    private readonly minLevel: LogLevel = 'info'
  ) {}

  debug(message: string, context?: LogContext): void {
    this.log('debug', message, context);
  }

  info(message: string, context?: LogContext): void {
    this.log('info', message, context);
  }

  warn(message: string, context?: LogContext): void {
    this.log('warn', message, context);
  }

  error(message: string, context?: LogContext, err?: Error): void {
    this.log('error', message, {
      ...context,
      error_message: err?.message,
      error_stack: err?.stack,
    });
  }

  private log(level: LogLevel, message: string, context?: LogContext): void {
    if (!this.shouldLog(level)) return;

    const entry = {
      timestamp: new Date().toISOString(),
      level,
      service: this.service,
      message,
      ...context,
    };

    const line = JSON.stringify(entry);
    if (level === 'error') {
      console.error(line);
    } else if (level === 'warn') {
      console.warn(line);
    } else {
      console.log(line);
    }
  }

  private shouldLog(level: LogLevel): boolean {
    const levels: LogLevel[] = ['debug', 'info', 'warn', 'error'];
    return levels.indexOf(level) >= levels.indexOf(this.minLevel);
  }
}
