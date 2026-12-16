import type { components } from "./api.gen";

export type ChatMessage = components["schemas"]["ChatMessage"];

type ChatEntry = ChatMessage & { id: number; html?: string };

const storageKey = "dank-reader:chat:v1";
const maxTurns = 15;

export function readConversation(): ChatEntry[] {
  try {
    const value: unknown = JSON.parse(
      sessionStorage.getItem(storageKey) ?? "[]",
    );

    if (
      Array.isArray(value) &&
      value.every(
        (m) =>
          m &&
          Number.isSafeInteger(m.id) &&
          (m.html === undefined || typeof m.html === "string") &&
          (m.role === "user" || m.role === "assistant") &&
          typeof m.content === "string",
      )
    ) {
      return value.slice(-2 * maxTurns);
    }
  } catch {
    // The conversation still works in memory when tab storage is unavailable.
  }

  return [];
}

export function saveConversation(messages: ChatEntry[]) {
  try {
    sessionStorage.setItem(
      storageKey,
      JSON.stringify(messages.slice(-2 * maxTurns)),
    );
  } catch {
    // Storage is optional.
  }
}

export function chatContext(
  messages: ChatMessage[],
  question: string,
): ChatMessage[] {
  const context = messages
    .slice(-2 * maxTurns)
    .map(({ role, content }) => ({ role, content }));
  let chars =
    question.length + context.reduce((sum, m) => sum + m.content.length, 0);

  while (
    context.length &&
    (chars > 100_000 || context.some((m) => m.content.length > 32_768))
  ) {
    for (const message of context.splice(0, 2)) chars -= message.content.length;
  }

  return [...context, { role: "user", content: question }];
}

export async function prepareAttachment(file: File): Promise<string> {
  if (file.size > 20 * 1024 * 1024)
    throw new Error("Choose an image smaller than 20 MiB.");

  const image = await createImageBitmap(file);

  try {
    const scale = Math.min(1, 512 / Math.max(image.width, image.height));
    const canvas = document.createElement("canvas");
    canvas.width = Math.max(1, Math.round(image.width * scale));
    canvas.height = Math.max(1, Math.round(image.height * scale));
    const context = canvas.getContext("2d");
    if (!context) throw new Error("Your browser could not prepare the image.");

    context.fillStyle = "white";
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(image, 0, 0, canvas.width, canvas.height);

    return canvas.toDataURL("image/jpeg", 0.7).split(",")[1];
  } finally {
    image.close();
  }
}
