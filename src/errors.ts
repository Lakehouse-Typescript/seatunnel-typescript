/** Stable codes let callers decide whether to correct a job or retry a run. */
export class SeaTunnelError extends Error {
  readonly code: string;
  constructor(code: string, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'SeaTunnelError';
    this.code = code;
  }
}

export function failure(code: string, where: string, cause: unknown): SeaTunnelError {
  const message = cause instanceof Error ? cause.message : String(cause);
  return new SeaTunnelError(cause instanceof SeaTunnelError ? cause.code : code, where + ': ' + message, {
    cause,
  });
}

export function invalid(message: string): never {
  throw new SeaTunnelError('CONFIG', message);
}
