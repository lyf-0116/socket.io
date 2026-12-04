export const OFFSET_MARKER_PREFIX = "socket.io-offset:";

export function encodeOffsetMarker(offset: string): string {
  return `${OFFSET_MARKER_PREFIX}${offset}`;
}

export function decodeOffsetMarker(value: unknown): string | undefined {
  if (typeof value !== "string" || !value.startsWith(OFFSET_MARKER_PREFIX)) {
    return undefined;
  }

  const offset = value.slice(OFFSET_MARKER_PREFIX.length);
  return offset.length > 0 ? offset : undefined;
}
