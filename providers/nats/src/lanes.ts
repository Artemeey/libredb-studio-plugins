/** `work` for each of `items`, at most `atOnce` together, their answers in the order of the items. */
export async function eachOf<Item, Done>(
  items: readonly Item[],
  atOnce: number,
  work: (item: Item) => Promise<Done>,
): Promise<readonly Done[]> {
  const done: Done[] = [];
  let next = 0;
  const lane = async (): Promise<void> => {
    while (next < items.length) {
      const at = next;
      next += 1;
      try {
        // oxlint-disable-next-line no-await-in-loop -- a lane takes the next item once its last one is done.
        done[at] = await work(items[at] as Item);
      } catch (error) {
        // The call has failed, so no lane takes another one.
        next = items.length;
        throw error;
      }
    }
  };
  await Promise.all(Array.from({ length: atOnce }, lane));
  return done;
}
