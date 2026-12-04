export const OFFSET_MARKER_PREFIX = "socket.io-offset:";

export function parseOffsetMarker(args: unknown[]): string | undefined {
  const lastIndex = args.length - 1;
  const lastArg = args[lastIndex];

  if (
    typeof lastArg !== "string" ||
    !lastArg.startsWith(OFFSET_MARKER_PREFIX)
  ) {
    return undefined;
  }

  const offset = lastArg.slice(OFFSET_MARKER_PREFIX.length);
  if (offset.length === 0) {
    return undefined;
  }

  args.splice(lastIndex, 1);
  return offset;
}
