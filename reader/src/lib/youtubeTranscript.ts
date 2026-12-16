import { apiGet, apiPost } from "./api";
import type { components } from "./api.gen";

export type YouTubeTranscript = components["schemas"]["VideoTranscriptOut"];

const TRANSCRIPT = "/api/reader/youtube/videos/{video_id}/transcript";

export function fetchYouTubeTranscript(
  videoId: string,
  collect = false,
  signal?: AbortSignal,
): Promise<YouTubeTranscript> {
  if (!/^[A-Za-z0-9_-]{11}$/.test(videoId))
    return Promise.reject(
      new Error("This video does not have a valid YouTube ID."),
    );

  const options = { params: { video_id: videoId }, signal };

  return collect
    ? apiPost(`${TRANSCRIPT}/collect`, {}, options)
    : apiGet(TRANSCRIPT, options);
}
