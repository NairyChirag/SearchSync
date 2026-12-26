export function percentile(values: number[], part: number): number {
  const sorted = values.toSorted((a, b) => a - b);
  return sorted[Math.max(0, Math.ceil(part * sorted.length) - 1)] ?? Number.NaN;
}

export const summary = (ms: number[]): string =>
  `${percentile(ms, 0.5)} ms (p50), ${percentile(ms, 0.95)} ms (p95), ` +
  `${percentile(ms, 0.99)} ms (p99), ${Math.max(...ms)} ms (slowest of ${ms.length})`;
