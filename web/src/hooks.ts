import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { DependencyList } from "react";
import {
  AuthError,
  fetchThreadRoom,
  getAuthRejection,
  getToken,
  RequestAbortedError,
  setToken,
  subscribeAuthRejection,
  subscribeToken,
  waitThreadRoom,
} from "./api";
import type { RoomMessage, ThreadRoomHead } from "./types";

export const DEFAULT_POLL_MS = 5000;

export interface LiveControls {
  live: boolean;
  pollMs: number;
  refreshNonce: number;
  toggleLive: () => void;
  refresh: () => void;
}

export const LiveContext = createContext<LiveControls>({
  live: true,
  pollMs: DEFAULT_POLL_MS,
  refreshNonce: 0,
  toggleLive: () => {},
  refresh: () => {},
});

export function useLive(): LiveControls {
  return useContext(LiveContext);
}

export interface Route {
  name: string;
  id?: string;
  anchor?: string;
}

export function parseRoute(hash: string): Route {
  const withoutLeadingHash = hash.replace(/^#\/?/, "");
  const [beforeSecondHash, inlineFragment] = withoutLeadingHash.split("#");
  const [pathPart, queryPart] = (beforeSecondHash ?? "").split("?");
  const parts = (pathPart ?? "").split("/").filter(Boolean);

  let anchor: string | undefined;
  if (queryPart) {
    const parameters = new URLSearchParams(queryPart);
    const anchorParameter = parameters.get("anchor");
    if (anchorParameter) {
      anchor = anchorParameter;
    }
  }
  if (!anchor && inlineFragment) {
    anchor = decodeURIComponent(inlineFragment);
  }

  if (parts.length === 0) return { name: "overview", anchor };
  const name = parts[0] ?? "overview";
  const rest = parts[1];
  if (name === "thread" && rest) {
    return { name: "thread", id: decodeURIComponent(rest), anchor };
  }
  if (name === "mail" && rest) {
    return { name: "mailbox", id: decodeURIComponent(rest), anchor };
  }
  return { name, anchor };
}

export function navigate(hash: string): void {
  window.location.hash = hash;
}

export function navigateToThread(threadId: string, anchor?: string): void {
  const basePath = `/thread/${encodeURIComponent(threadId)}`;
  if (anchor) {
    navigate(`${basePath}?anchor=${encodeURIComponent(anchor)}`);
    return;
  }
  navigate(basePath);
}

export function replaceRouteAnchor(basePath: string, anchor: string): void {
  const normalizedBase = basePath.startsWith("/") ? basePath : `/${basePath}`;
  const nextHash = `#${normalizedBase}?anchor=${encodeURIComponent(anchor)}`;
  if (typeof window.history?.replaceState === "function") {
    window.history.replaceState(null, "", nextHash);
  }
}

export function replaceThreadAnchor(threadId: string, anchor: string): void {
  replaceRouteAnchor(`/thread/${encodeURIComponent(threadId)}`, anchor);
}

export function scrollToAnchor(anchorId: string): boolean {
  const targetElement = document.getElementById(anchorId);
  if (!targetElement) {
    return false;
  }
  targetElement.scrollIntoView({ behavior: "smooth", block: "center" });
  targetElement.classList.remove("anchor-flash");
  void targetElement.offsetWidth;
  targetElement.classList.add("anchor-flash");
  return true;
}

export function useRoute(): Route {
  const [route, setRoute] = useState<Route>(() => parseRoute(window.location.hash));
  useEffect(() => {
    const onHashChange = () => setRoute(parseRoute(window.location.hash));
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);
  return route;
}

interface PolledState<T> {
  data: T | null;
  error: string | null;
  reload: () => void;
}

// Fetches on mount and then re-fetches on a fixed interval, cancelling stale
// requests and ignoring errors that resolve after unmount. A 401 clears the
// token (which the App observes) and is surfaced as an AuthError.
export function usePolledFetch<T>(
  fetcher: () => Promise<T>,
  dependencies: DependencyList,
  intervalMs = 5000,
): PolledState<T> {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [nonce, setNonce] = useState(0);
  const fetcherRef = useRef(fetcher);
  fetcherRef.current = fetcher;

  useEffect(() => {
    let alive = true;
    const load = () => {
      fetcherRef
        .current()
        .then((result) => {
          if (alive) {
            setData(result);
            setError(null);
          }
        })
        .catch((err: unknown) => {
          if (!alive) return;
          if (err instanceof AuthError) return; // App handles sign-out.
          setError(err instanceof Error ? err.message : String(err));
        });
    };
    load();
    const timer = Number.isFinite(intervalMs) && intervalMs > 0
      ? window.setInterval(load, intervalMs)
      : null;
    return () => {
      alive = false;
      if (timer !== null) window.clearInterval(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...dependencies, nonce, intervalMs]);

  const reload = useCallback(() => setNonce((value) => value + 1), []);
  return useMemo(() => ({ data, error, reload }), [data, error, reload]);
}

// One-shot fetch for values loaded once per mount.
export function useFetch<T>(fetcher: () => Promise<T>, dependencies: DependencyList) {
  return usePolledFetch<T>(fetcher, dependencies, 0);
}

// Keeps the API client's token in sync with a React state value so the App can
// react to sign-in and sign-out.
export function useTokenState(): [string, (value: string) => void] {
  const [token, setLocalToken] = useState<string>(() => getToken());
  useEffect(() => subscribeToken(setLocalToken), []);
  return [token, setToken];
}

export function useAuthRejection(): string {
  const [rejection, setLocalRejection] = useState<string>(() => getAuthRejection());
  useEffect(() => subscribeAuthRejection(setLocalRejection), []);
  return rejection;
}

export function mergeRoomMessages(
  existing: RoomMessage[],
  incoming: RoomMessage[],
): RoomMessage[] {
  if (incoming.length === 0) {
    return existing;
  }
  const messagesBySequence = new Map<number, RoomMessage>();
  for (const entry of existing) {
    messagesBySequence.set(entry.seq, entry);
  }
  for (const entry of incoming) {
    messagesBySequence.set(entry.seq, entry);
  }
  return Array.from(messagesBySequence.values()).sort((left, right) => left.seq - right.seq);
}

function sleepWithAbort(milliseconds: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) {
    return Promise.resolve(false);
  }
  return new Promise((resolve) => {
    const timer = window.setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve(true);
    }, milliseconds);
    const onAbort = () => {
      window.clearTimeout(timer);
      resolve(false);
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

export interface LiveRoomOptions {
  live: boolean;
  refreshNonce: number;
  waitTimeoutMs?: number;
  onPresenceChange?: () => void;
}

export interface LiveRoomState {
  roomHead: ThreadRoomHead | undefined;
  messages: RoomMessage[];
  loaded: boolean;
  error: string | null;
  liveError: string | null;
  reload: () => void;
  appendMessage: (message: RoomMessage) => void;
}

// Loads a room snapshot via /room and keeps it live via long-polling /room/wait.
// Pauses long-polling cleanly when live is false and aborts in-flight waits on unmount.
export function useLiveRoom(threadId: string, options: LiveRoomOptions): LiveRoomState {
  const { live, refreshNonce, waitTimeoutMs = 15_000, onPresenceChange } = options;
  const [roomHead, setRoomHead] = useState<ThreadRoomHead | undefined>(undefined);
  const [messages, setMessages] = useState<RoomMessage[]>([]);
  const [loaded, setLoaded] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [liveError, setLiveError] = useState<string | null>(null);
  const [reloadNonce, setReloadNonce] = useState<number>(0);

  const onPresenceChangeRef = useRef(onPresenceChange);
  onPresenceChangeRef.current = onPresenceChange;
  const loadedThreadRef = useRef<string | null>(null);
  const hasLoadedRef = useRef<boolean>(false);

  useEffect(() => {
    const abortController = new AbortController();
    let disposed = false;

    if (loadedThreadRef.current !== threadId) {
      loadedThreadRef.current = threadId;
      hasLoadedRef.current = false;
      setRoomHead(undefined);
      setMessages([]);
      setLoaded(false);
      setError(null);
      setLiveError(null);
    }

    async function run() {
      let cursorSequence = 0;
      let eventCursor: string | undefined;
      let consecutiveErrors = 0;

      while (!disposed && !abortController.signal.aborted) {
        try {
          const snapshot = await fetchThreadRoom(threadId, abortController.signal);
          if (disposed || abortController.signal.aborted) {
            return;
          }
          hasLoadedRef.current = true;
          consecutiveErrors = 0;
          setRoomHead(snapshot.room);
          setMessages(snapshot.messages);
          setLoaded(true);
          setError(null);
          setLiveError(null);
          cursorSequence = snapshot.throughSequence;
          break;
        } catch (initialError: unknown) {
          if (disposed || abortController.signal.aborted) {
            return;
          }
          if (initialError instanceof AuthError || initialError instanceof RequestAbortedError) {
            return;
          }
          const message =
            initialError instanceof Error ? initialError.message : String(initialError);
          if (hasLoadedRef.current) {
            setLiveError(message);
          } else {
            setError(message);
          }
          if (!live) {
            return;
          }
          consecutiveErrors += 1;
          const delayMs = Math.min(5_000, 1_500 * consecutiveErrors);
          const shouldContinue = await sleepWithAbort(delayMs, abortController.signal);
          if (!shouldContinue || disposed) {
            return;
          }
        }
      }

      if (!live) {
        return;
      }

      while (!disposed && !abortController.signal.aborted) {
        try {
          const waitResult = await waitThreadRoom(threadId, {
            afterSequence: cursorSequence,
            eventCursor,
            timeoutMs: waitTimeoutMs,
            limit: 200,
            signal: abortController.signal,
          });
          if (disposed || abortController.signal.aborted) {
            return;
          }

          consecutiveErrors = 0;
          setLiveError(null);

          // A pin or cleanup can change already displayed entries without
          // advancing the room sequence. Replace the snapshot in that case.
          if (
            threadId === "lobby" &&
            (waitResult.cursorExpired || waitResult.events?.some((event) => event.type === "lobby.history_changed"))
          ) {
            setReloadNonce((value) => value + 1);
            return;
          }

          if (waitResult.eventCursor) {
            eventCursor = waitResult.eventCursor;
          }
          if (waitResult.throughSequence > cursorSequence) {
            cursorSequence = waitResult.throughSequence;
          }

          if (waitResult.messages.length > 0) {
            const incoming = waitResult.messages;
            const latestIncoming = incoming[incoming.length - 1];
            setMessages((previous) => mergeRoomMessages(previous, incoming));
            setRoomHead((previous) => {
              const nextHeadSequence = Math.max(
                previous?.headSequence ?? 0,
                waitResult.headSequence,
                latestIncoming?.seq ?? 0,
              );
              if (!previous) {
                return {
                  threadId,
                  directoryName: "",
                  headSequence: nextHeadSequence,
                  createdAt: latestIncoming?.createdAt ?? "",
                  updatedAt: latestIncoming?.createdAt ?? "",
                };
              }
              return {
                ...previous,
                headSequence: nextHeadSequence,
                updatedAt: latestIncoming?.createdAt ?? previous.updatedAt,
              };
            });

            if (incoming.some((entry) => entry.kind === "presence")) {
              onPresenceChangeRef.current?.();
            }
          } else if (!waitResult.timedOut) {
            // Avoid tight loops if the wait returned early on non-room events.
            const shouldContinue = await sleepWithAbort(250, abortController.signal);
            if (!shouldContinue || disposed) {
              return;
            }
          }
        } catch (waitError: unknown) {
          if (disposed || abortController.signal.aborted) {
            return;
          }
          if (waitError instanceof AuthError || waitError instanceof RequestAbortedError) {
            return;
          }
          consecutiveErrors += 1;
          const message = waitError instanceof Error ? waitError.message : String(waitError);
          setLiveError(message);
          const delayMs = Math.min(5_000, 1_500 * consecutiveErrors);
          const shouldContinue = await sleepWithAbort(delayMs, abortController.signal);
          if (!shouldContinue || disposed) {
            return;
          }
        }
      }
    }

    void run();

    return () => {
      disposed = true;
      abortController.abort();
    };
  }, [threadId, live, refreshNonce, reloadNonce, waitTimeoutMs]);

  const reload = useCallback(() => setReloadNonce((value) => value + 1), []);
  const appendMessage = useCallback(
    (message: RoomMessage) => {
      setMessages((previous) => mergeRoomMessages(previous, [message]));
      setRoomHead((previous) => {
        if (!previous) {
          return {
            threadId,
            directoryName: "",
            headSequence: message.seq,
            createdAt: message.createdAt,
            updatedAt: message.createdAt,
          };
        }
        return {
          ...previous,
          headSequence: Math.max(previous.headSequence, message.seq),
          updatedAt: message.createdAt || previous.updatedAt,
        };
      });
    },
    [threadId],
  );

  return useMemo(
    () => ({
      roomHead,
      messages,
      loaded,
      error,
      liveError,
      reload,
      appendMessage,
    }),
    [roomHead, messages, loaded, error, liveError, reload, appendMessage],
  );
}
