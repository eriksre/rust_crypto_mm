/**
 * Packs groups of statements into D1 batches of at most `maxPerBatch` statements, never splitting a
 * group across two batches. Each `db.batch()` call is its own transaction, so a group that must land
 * together (a history insert plus its `latest_*` upsert) stays atomic even when the request as a
 * whole needs several batches. Order is preserved.
 */
export function packStatementGroups<T>(groups: ReadonlyArray<ReadonlyArray<T>>, maxPerBatch: number): T[][] {
  if (!Number.isInteger(maxPerBatch) || maxPerBatch < 1) {
    throw new RangeError(`maxPerBatch must be a positive integer, got ${maxPerBatch}`);
  }
  const batches: T[][] = [];
  let current: T[] = [];
  for (const group of groups) {
    if (group.length === 0) {
      continue;
    }
    if (group.length > maxPerBatch) {
      throw new RangeError(`statement group of ${group.length} exceeds the ${maxPerBatch}-statement batch limit`);
    }
    if (current.length + group.length > maxPerBatch) {
      batches.push(current);
      current = [];
    }
    current.push(...group);
  }
  if (current.length > 0) {
    batches.push(current);
  }
  return batches;
}
