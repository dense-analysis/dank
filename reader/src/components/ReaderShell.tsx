import {
  type CSSProperties,
  type ReactNode,
  useEffect,
  useRef,
  useState,
} from "react";
import { useReaderPreferences } from "../hooks/useReaderPreferences";
import { readingFonts } from "../lib/preferences";

const storageKey = "dank-reader:sidebar-width:v1";
const minWidth = 200;
const maxWidth = 560;
const minContentWidth = 540;
const keyStep = 16;

function savedWidth() {
  try {
    const width = Number(localStorage.getItem(storageKey));

    if (Number.isInteger(width) && width >= minWidth && width <= maxWidth)
      return width;
  } catch {
    // Storage may be disabled.
  }

  return null;
}

// Keep resizing local to the shell so pointer moves don't re-render feed cards.
export function ReaderShell({
  navigation,
  children,
}: {
  navigation: ReactNode;
  children: ReactNode;
}) {
  const { preferences } = useReaderPreferences();
  const [viewport, setViewport] = useState(() => window.innerWidth);
  const [preferred, setPreferred] = useState(savedWidth);
  const [preview, setPreview] = useState<number | null>(null);
  const drag = useRef<{ id: number; offset: number; start: number } | null>(
    null,
  );

  useEffect(() => {
    const resize = () => setViewport(window.innerWidth);
    window.addEventListener("resize", resize);

    return () => window.removeEventListener("resize", resize);
  }, []);

  // Keep room for the feed without overwriting a wider desktop preference.
  const limit = Math.max(
    minWidth,
    Math.min(maxWidth, Math.floor(viewport / 3), viewport - minContentWidth),
  );
  const clamp = (value: number) =>
    Math.max(minWidth, Math.min(limit, Math.round(value)));
  const width = clamp(preview ?? preferred ?? (viewport <= 1190 ? 216 : 248));

  function save(next: number | null) {
    setPreferred(next);

    try {
      if (next === null) localStorage.removeItem(storageKey);
      else localStorage.setItem(storageKey, String(next));
    } catch {
      // Keep the width for this session when storage is unavailable.
    }
  }

  function cancelDrag() {
    drag.current = null;
    setPreview(null);
  }

  return (
    <div
      className="app-shell"
      data-fit-image-previews={preferences.fitImagePreviews}
      data-fit-video-previews={preferences.fitVideoPreviews}
      style={
        {
          "--reading-font": readingFonts[preferences.font].family,
          "--reading-size": `${preferences.fontSize}px`,
          "--sidebar-width": `${width}px`,
        } as CSSProperties
      }
    >
      <a className="skip-link" href="#main">
        Skip to content
      </a>
      <aside>
        {navigation}
        <hr
          className="sidebar-resizer"
          aria-label="Resize sidebar"
          aria-controls="reader-navigation"
          aria-orientation="vertical"
          aria-valuemin={minWidth}
          aria-valuemax={limit}
          aria-valuenow={width}
          aria-valuetext={`${width} pixels`}
          title="Drag or use the arrow keys to resize. Double-click or press Enter to reset."
          tabIndex={0}
          data-dragging={preview !== null}
          onPointerDown={(event) => {
            if (!event.isPrimary || event.button !== 0) return;

            event.currentTarget.setPointerCapture(event.pointerId);
            drag.current = {
              id: event.pointerId,
              offset: event.clientX - width,
              start: width,
            };
            setPreview(width);
          }}
          onPointerMove={(event) => {
            if (drag.current?.id === event.pointerId)
              setPreview(clamp(event.clientX - drag.current.offset));
          }}
          onPointerUp={(event) => {
            if (drag.current?.id !== event.pointerId) return;

            const next = clamp(event.clientX - drag.current.offset);

            if (next !== drag.current.start) save(next);

            cancelDrag();
          }}
          onLostPointerCapture={cancelDrag}
          onDoubleClick={() => save(null)}
          onKeyDown={(event) => {
            if (event.key === "Escape" && drag.current) {
              event.currentTarget.releasePointerCapture(drag.current.id);
              cancelDrag();

              return;
            }

            if (drag.current || event.altKey || event.ctrlKey || event.metaKey)
              return;

            switch (event.key) {
              case "ArrowLeft":
                save(clamp(width - keyStep));
                break;
              case "ArrowRight":
                save(clamp(width + keyStep));
                break;
              case "Home":
                save(minWidth);
                break;
              case "End":
                save(limit);
                break;
              case "Enter":
                save(null);
                break;
              default:
                return;
            }

            event.preventDefault();
          }}
        />
      </aside>
      {children}
    </div>
  );
}
