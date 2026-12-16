import { useQuery } from "@tanstack/react-query";
import DOMPurify from "dompurify";
import {
  ArrowUp,
  FileText,
  ImagePlus,
  MessageCircle,
  Plus,
  Search,
  X,
} from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { apiGet, apiPost } from "../lib/api";
import {
  chatContext,
  prepareAttachment,
  readConversation,
  saveConversation,
} from "../lib/chat";
import { type ChatUpdate, watchChat } from "../lib/chatStream";
import "../chat.css";

const prompts = [
  {
    icon: FileText,
    label: "Daily briefing",
    question:
      "Summarize the main developments in collected posts from the past 24 hours. Cite the sources.",
  },
  {
    icon: Search,
    label: "Compare coverage",
    question:
      "Which recent story are several sources covering, and how do their accounts differ?",
  },
];

export function AgentChat() {
  const latest = useQuery({
    queryKey: ["agent-briefing"],
    queryFn: ({ signal }) => apiGet("/api/reader/agent/briefing", { signal }),
  });
  const briefing = latest.data?.briefing;
  const [update, setUpdate] = useState<ChatUpdate>();
  const [history, setHistory] = useState(readConversation);
  const [draft, setDraft] = useState("");
  const [attachment, setAttachment] = useState<{
    name: string;
    data: string;
  }>();
  const [preparing, setPreparing] = useState(false);
  const [pending, setPending] = useState("");
  const [error, setError] = useState("");
  const active = useRef<AbortController | null>(null);
  const input = useRef<HTMLTextAreaElement>(null);
  const file = useRef<HTMLInputElement>(null);
  const answerStart = useRef<HTMLDivElement>(null);

  useEffect(() => () => active.current?.abort(), []);

  async function send(question: string) {
    const content = question.trim();
    if (!content || active.current || preparing) return;

    const controller = new AbortController();
    active.current = controller;
    setPending(content);
    setUpdate(undefined);
    setDraft(content);
    setError("");

    try {
      const job = await apiPost(
        "/api/reader/agent/chat",
        {
          messages: chatContext(history, content),
          image_base64: attachment?.data,
        },
        { signal: controller.signal },
      );

      const response = await watchChat(job.id, controller.signal, setUpdate);
      const id = (history.at(-1)?.id ?? 0) + 1;
      const next = [
        ...history,
        { id, role: "user" as const, content },
        {
          id: id + 1,
          role: "assistant" as const,
          content: response.markdown,
          html: response.html,
        },
      ];
      saveConversation(next);
      setHistory(next);
      setDraft("");
      setAttachment(undefined);
      requestAnimationFrame(() =>
        answerStart.current?.scrollIntoView({ block: "start" }),
      );
    } catch (cause) {
      if (!controller.signal.aborted) {
        setError(
          cause instanceof Error
            ? cause.message
            : "The question could not be sent.",
        );
      }
    } finally {
      active.current = null;
      setPending("");
    }
  }

  async function attach(image: File) {
    setError("");
    setPreparing(true);

    try {
      setAttachment({ name: image.name, data: await prepareAttachment(image) });
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "The image could not be read.",
      );
    } finally {
      setPreparing(false);
    }
  }

  return (
    <section className="agent-chat" aria-label="Research conversation">
      {briefing && (
        <details className="chat-briefing">
          <summary>
            <FileText size={17} /> Latest briefing{" "}
            <time dateTime={briefing.window_end}>
              Ending{" "}
              {new Date(briefing.window_end).toLocaleString(undefined, {
                day: "numeric",
                month: "short",
                year: "numeric",
                hour: "2-digit",
                minute: "2-digit",
                timeZone: "UTC",
              })}{" "}
              UTC
            </time>
          </summary>
          <div className="chat-answer">
            <ChatMarkdown html={briefing.html} />
          </div>
        </details>
      )}
      {latest.isError && (
        <p className="chat-error" role="alert">
          Could not load the latest briefing.{" "}
          <button
            type="button"
            className="secondary-button"
            onClick={() => void latest.refetch()}
          >
            Retry
          </button>
        </p>
      )}
      {!history.length && !pending && (
        <div className="chat-welcome">
          <MessageCircle size={25} strokeWidth={1.5} aria-hidden />
          <h2>What’s happening in your sources?</h2>
          <div className="chat-prompts">
            {prompts.map(({ icon: Icon, label, question }) => (
              <button
                type="button"
                className="secondary-button"
                key={label}
                onClick={() => void send(question)}
                disabled={preparing}
              >
                <Icon size={15} /> {label}
              </button>
            ))}
          </div>
        </div>
      )}
      {history.length > 0 && (
        <button
          type="button"
          className="secondary-button chat-reset"
          disabled={!!pending || preparing}
          onClick={() => {
            setHistory([]);
            saveConversation([]);
            setDraft("");
            setError("");
            setAttachment(undefined);
            input.current?.focus();
          }}
        >
          <Plus size={15} /> New chat
        </button>
      )}
      <div className="chat-history" aria-live="polite">
        {history.map((message, index) =>
          message.role === "assistant" ? (
            <div
              className="chat-answer"
              key={message.id}
              ref={index === history.length - 1 ? answerStart : undefined}
            >
              <strong className="chat-speaker">DANK</strong>
              <ChatMarkdown html={message.html ?? ""} />
            </div>
          ) : (
            <p className="chat-question" key={message.id}>
              {message.content}
            </p>
          ),
        )}
        {pending && (
          <>
            <p className="chat-question">{pending}</p>
            {update?.markdown && (
              <div className="chat-partial">{update.markdown}</div>
            )}
            <p className="chat-pending" role="status">
              {update?.message || "DANK is looking into your question…"}
            </p>
          </>
        )}
      </div>
      <form
        className="chat-composer"
        onSubmit={(event) => {
          event.preventDefault();
          void send(draft);
        }}
      >
        <label htmlFor="chat-question">Your question</label>
        <textarea
          id="chat-question"
          ref={input}
          rows={3}
          maxLength={16000}
          placeholder="Ask about a story, source or topic…"
          value={pending ? "" : draft}
          disabled={!!pending}
          onChange={(event) => setDraft(event.target.value)}
          onKeyDown={(event) => {
            if (
              event.key === "Enter" &&
              !event.shiftKey &&
              !event.nativeEvent.isComposing
            ) {
              event.preventDefault();
              void send(draft);
            }
          }}
        />
        <div className="chat-actions">
          <input
            type="file"
            ref={file}
            hidden
            accept="image/png,image/jpeg,image/webp,image/gif,image/avif"
            onChange={(event) => {
              const selected = event.target.files?.[0];
              event.target.value = "";
              if (selected) void attach(selected);
            }}
          />
          {attachment ? (
            <button
              type="button"
              className="chat-attachment"
              disabled={!!pending}
              aria-label={`Remove ${attachment.name}`}
              onClick={() => setAttachment(undefined)}
            >
              <img alt="" src={`data:image/jpeg;base64,${attachment.data}`} />{" "}
              {attachment.name} <X size={14} />
            </button>
          ) : (
            <button
              type="button"
              className="secondary-button"
              onClick={() => file.current?.click()}
              disabled={!!pending || preparing}
            >
              <ImagePlus size={16} />{" "}
              {preparing ? "Preparing image…" : "Attach image"}
            </button>
          )}
          <button
            type="submit"
            className="primary-button"
            disabled={!!pending || preparing || !draft.trim()}
          >
            Send <ArrowUp size={16} />
          </button>
        </div>
      </form>
      {error && (
        <p className="chat-error" role="alert">
          {error}
        </p>
      )}
    </section>
  );
}

function ChatMarkdown({ html }: { html: string }) {
  const container = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const fragment = DOMPurify.sanitize(html, {
      RETURN_DOM_FRAGMENT: true,
      ALLOWED_TAGS: [
        "p",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "ul",
        "ol",
        "li",
        "strong",
        "em",
        "blockquote",
        "code",
        "pre",
        "hr",
        "br",
        "a",
        "table",
        "thead",
        "tbody",
        "tr",
        "th",
        "td",
      ],
      ALLOWED_ATTR: ["href", "start"],
      ALLOWED_URI_REGEXP: /^https?:\/\//i,
    });

    for (const link of fragment.querySelectorAll<HTMLAnchorElement>(
      "a[href]",
    )) {
      link.target = "_blank";
      link.rel = "noreferrer";
    }

    container.current?.replaceChildren(fragment);
  }, [html]);

  return <div ref={container} />;
}
