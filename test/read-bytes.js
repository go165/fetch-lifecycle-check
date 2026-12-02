export async function readBytes(reader, length) {
  const result = new Uint8Array(length);
  let offset = 0;
  while (offset < length) {
    const { value, done } = await reader.read();
    if (done || value.length > length - offset) {
      throw new Error(`Expected ${length} bytes, received ${offset + (value?.length ?? 0)}`);
    }
    result.set(value, offset);
    offset += value.length;
  }
  return result;
}
