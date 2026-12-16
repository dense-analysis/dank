import { apiUrl } from "./api";
import type { components } from "./api.gen";

export type ChatUpdate = components["schemas"]["ChatUpdate"];

export async function watchChat(
  id: string,
  signal: AbortSignal,
  onUpdate: (update: ChatUpdate) => void,
): Promise<ChatUpdate> {
  signal.throwIfAborted();

  return new Promise((resolve, reject) => {
    const events = new EventSource(
      apiUrl("/api/reader/agent/chat/{job_id}/events", { job_id: id }),
    );
    let reconnectTimer: ReturnType<typeof setTimeout> | undefined;

    function close() {
      events.close();
      clearTimeout(reconnectTimer);
      signal.removeEventListener("abort", abort);
    }

    function abort() {
      close();
      reject(signal.reason);
    }

    function fail(message: string) {
      close();
      reject(new Error(message));
    }

    signal.addEventListener("abort", abort, { once: true });
    events.onopen = () => {
      clearTimeout(reconnectTimer);
      reconnectTimer = undefined;
    };
    events.onmessage = (event: MessageEvent<string>) => {
      try {
        const update: ChatUpdate = JSON.parse(event.data);

        switch (update.status) {
          case "running":
            onUpdate(update);
            break;
          case "completed":
            close();
            resolve(update);
            break;
          case "failed":
            fail(update.message);
            break;
          default:
            fail("DANK sent an unreadable chat update.");
        }
      } catch {
        fail("DANK sent an unreadable chat update.");
      }
    };
    events.onerror = () => {
      if (events.readyState === EventSource.CLOSED) {
        fail("The chat connection closed. Send the question again.");
      } else if (!reconnectTimer) {
        // EventSource reconnects automatically. Each subscription receives
        // the latest snapshot, including answers completed while offline.
        reconnectTimer = setTimeout(
          () => fail("Lost connection to DANK. Please try again."),
          30_000,
        );
      }
    };
  });
}
