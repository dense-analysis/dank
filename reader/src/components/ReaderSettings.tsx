import { Check, CircleAlert, RotateCcw } from "lucide-react";
import { useReaderPreferences } from "../hooks/useReaderPreferences";
import {
  defaultPreferences,
  type ReadingFont,
  readingFonts,
} from "../lib/preferences";
import type { SourcesPage } from "../lib/types";

export function ReaderSettings({ sources }: { sources?: SourcesPage }) {
  const { preferences, updatePreferences, preferencesError } =
    useReaderPreferences();

  return (
    <section className="reader-settings" aria-label="Reading preferences">
      <fieldset className="font-options">
        <legend>Reading font</legend>
        <p className="settings-help">
          For story titles, previews and articles. Navigation stays familiar.
        </p>
        <div className="font-choices">
          {(Object.keys(readingFonts) as ReadingFont[]).map((font) => (
            <label
              className={`font-choice ${preferences.font === font ? "selected" : ""}`}
              key={font}
            >
              <input
                type="radio"
                name="reading-font"
                value={font}
                checked={preferences.font === font}
                onChange={() => updatePreferences({ ...preferences, font })}
              />
              <span
                className="font-sample"
                style={{ fontFamily: readingFonts[font].family }}
                aria-hidden="true"
              >
                Ag
              </span>
              <strong>{readingFonts[font].name}</strong>
              <small>{readingFonts[font].description}</small>
            </label>
          ))}
        </div>
      </fieldset>
      <div className="size-setting">
        <div className="setting-label">
          <label htmlFor="article-size">Article text size</label>
          <output htmlFor="article-size">{preferences.fontSize} px</output>
        </div>
        <input
          id="article-size"
          type="range"
          min="16"
          max="26"
          step="1"
          value={preferences.fontSize}
          onChange={(event) =>
            updatePreferences({
              ...preferences,
              fontSize: Number(event.target.value),
            })
          }
        />
        <div className="range-labels" aria-hidden="true">
          <span>Smaller</span>
          <span>Larger</span>
        </div>
      </div>
      <div className="image-background-setting">
        <label htmlFor="auto-image-background">
          <input
            id="auto-image-background"
            type="checkbox"
            checked={preferences.autoImageBackground}
            aria-describedby="auto-image-background-help"
            onChange={(event) =>
              updatePreferences({
                ...preferences,
                autoImageBackground: event.target.checked,
              })
            }
          />
          Automatically improve image backgrounds
        </label>
        <p className="settings-help" id="auto-image-background-help">
          Use a light background when transparent images would otherwise be
          difficult to read. You can still change each image’s background.
        </p>
      </div>
      <fieldset className="media-preview-settings">
        <legend>Media previews</legend>
        <p className="settings-help">
          Fit Reddit and X frames to the media’s proportions, removing empty
          space. Turn off for wider frames. The full image or video stays
          visible.
        </p>
        <div className="image-background-setting">
          <label htmlFor="fit-image-previews">
            <input
              id="fit-image-previews"
              type="checkbox"
              checked={preferences.fitImagePreviews}
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  fitImagePreviews: event.target.checked,
                })
              }
            />
            Fit image previews to their aspect ratio
          </label>
        </div>
        <div className="image-background-setting">
          <label htmlFor="fit-video-previews">
            <input
              id="fit-video-previews"
              type="checkbox"
              checked={preferences.fitVideoPreviews}
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  fitVideoPreviews: event.target.checked,
                })
              }
            />
            Fit video previews to their aspect ratio
          </label>
        </div>
      </fieldset>
      <fieldset className="media-preview-settings">
        <legend>Raw media links</legend>
        <p className="settings-help" id="raw-media-links-help">
          Hide duplicate URLs when Reddit or X already shows an image or video
          preview. Links stay available if the media is missing or fails.
        </p>
        <div className="image-background-setting">
          <label htmlFor="hide-raw-image-links">
            <input
              id="hide-raw-image-links"
              type="checkbox"
              checked={preferences.hideRawImageLinks}
              aria-describedby="raw-media-links-help"
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  hideRawImageLinks: event.target.checked,
                })
              }
            />
            Hide raw image links
          </label>
        </div>
        <div className="image-background-setting">
          <label htmlFor="hide-raw-video-links">
            <input
              id="hide-raw-video-links"
              type="checkbox"
              checked={preferences.hideRawVideoLinks}
              aria-describedby="raw-media-links-help"
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  hideRawVideoLinks: event.target.checked,
                })
              }
            />
            Hide raw video links
          </label>
        </div>
      </fieldset>
      <fieldset className="reddit-reading-settings">
        <legend>Reddit reading</legend>
        <div className="image-background-setting">
          <label htmlFor="show-reddit-comments">
            <input
              id="show-reddit-comments"
              type="checkbox"
              checked={preferences.showRedditComments}
              aria-describedby="show-reddit-comments-help"
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  showRedditComments: event.target.checked,
                })
              }
            />
            Show captured comments
          </label>
          <p className="settings-help" id="show-reddit-comments-help">
            Read saved conversations beneath Reddit posts. Hiding them keeps the
            archived comments intact.
          </p>
        </div>
        <div className="image-background-setting">
          <label htmlFor="show-remote-content-labels">
            <input
              id="show-remote-content-labels"
              type="checkbox"
              checked={preferences.showRemoteContentLabels}
              aria-describedby="show-remote-content-labels-help"
              onChange={(event) =>
                updatePreferences({
                  ...preferences,
                  showRemoteContentLabels: event.target.checked,
                })
              }
            />
            Show remote content labels
          </label>
          <p className="settings-help" id="show-remote-content-labels-help">
            Mark videos that stream from an external source, such as Reddit,
            X.com or YouTube.
          </p>
        </div>
        <p className="settings-help">
          These are reading preferences. Video downloads, comment collection,
          comment limits and sorting are controlled by your collection
          configuration.
        </p>
      </fieldset>
      <section className="reading-preview" aria-label="Reading preview">
        <p className="eyebrow">A LITTLE PREVIEW</p>
        <h2>A quieter corner of the internet.</h2>
        <p className="preview-body">
          Good stories deserve a little room to breathe. Bring your favourite
          voices together, follow your curiosity, and settle into something
          worth your time.
        </p>
        <p className="preview-caption">Your reading, at your own pace.</p>
      </section>
      <div className="settings-footer">
        <p role="status">
          <Check size={15} /> Changes apply immediately.
        </p>
        <button
          type="button"
          className="text-button"
          onClick={() => updatePreferences({ ...defaultPreferences })}
        >
          <RotateCcw size={14} /> Reset to defaults
        </button>
      </div>
      <p className="settings-help">Your preferences stay in this browser.</p>
      {preferencesError && (
        <div className="error-banner" role="alert">
          <CircleAlert size={16} /> Browser storage is unavailable or full.
          These preferences will last until this page closes.
        </div>
      )}
      <fieldset className="media-preview-settings">
        <legend>Collection configuration</legend>
        <p className="settings-help">
          {sources ? (
            sources.in_database ? (
              <>
                DANK collects from sources saved in Postgres. Changes in Sources
                → Manage apply to the next collection.
              </>
            ) : (
              <>
                DANK collects from the source list loaded from{" "}
                <code>config.toml</code> at startup. Restart after editing the
                list, then refresh the source.
              </>
            )
          ) : (
            "The active source configuration is unavailable."
          )}
        </p>
        {sources?.ignored_toml_sources && (
          <p className="settings-help">
            The startup file also contains a <code>sources</code> list. DANK
            ignores it while Postgres supplies sources. You can keep it for
            file-based collection or remove it.
          </p>
        )}
        <p className="settings-help">
          Restart the native viewer after changing connection, session or path
          settings. With Docker, recreate the app with{" "}
          <code>make web ARGS='--force-recreate dank'</code> after file edits.
          It uses a startup copy and cannot tell whether the host file has
          changed.
        </p>
      </fieldset>
    </section>
  );
}
