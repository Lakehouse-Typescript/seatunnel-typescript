import { invalid } from './errors.js';

export function resolvePlugin<T>(
  builtins: Record<string, T>,
  extra: Record<string, T> | undefined,
  name: string,
): T {
  const matches = [...Object.entries(builtins), ...Object.entries(extra ?? {})].filter(
    ([key]) => key.toLowerCase() === name.toLowerCase(),
  );
  if (!matches.length) invalid('Unknown plugin ' + name);
  if (matches.length > 1) invalid('Conflicting plugin registrations for ' + name);
  return matches[0]![1]!;
}
