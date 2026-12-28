import { useInfiniteQuery } from "@tanstack/react-query";
import { fetchYouTubePlaylist } from "../lib/youtubePlaylists";

export function useYouTubePlaylistDetail(
  id: string,
  videoQuery: string,
  observeOnly = false,
) {
  return useInfiniteQuery({
    queryKey: ["youtube-playlist", id, videoQuery],
    queryFn: ({ pageParam, signal }) =>
      fetchYouTubePlaylist(id, pageParam, signal, videoQuery),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor ?? undefined,
    enabled: !!id && !observeOnly,
    placeholderData: (previous, query) =>
      query?.queryKey[1] === id ? previous : undefined,
  });
}
