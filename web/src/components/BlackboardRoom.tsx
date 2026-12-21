import { useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, KeyboardEvent, ReactNode } from "react";
import { api, AuthError, generateIdempotencyKey } from "../api";
import { fullTime, shortId, timeAgo } from "../format";
import { replaceRouteAnchor, scrollToAnchor } from "../hooks";
import { toast } from "../toast";
import type {
  Artifact,
  NudgeRoomResult,
  PostRoomMessageRequest,
  PostRoomMessageResult,
  RoomAuthor,
  RoomEntryKind,
  RoomMessage,
  RoomMessageKind,
  ThreadRoomHead,
} from "../types";
import { BellIcon, SendIcon, ThreadIcon } from "./Icons";
import { Card, Empty, SectionHead } from "./ui";

export const ROOM_MESSAGE_KINDS: readonly RoomMessageKind[] = [
  "guidance",
  "decision",
  "contract",
  "question",
  "answer",
  "finding",
  "gotcha",
];

const FILTERABLE_ROOM_KINDS: readonly RoomEntryKind[] = [
  ...ROOM_MESSAGE_KINDS,
  "presence",
];

const ALL_CHANNELS_VALUE = "*";
const ALL_KINDS_VALUE = "*";
const CUSTOM_CHANNEL_OPTION = "__custom__";

const INLINE_TOKEN_PATTERN =
  /(^|[^a-zA-Z0-9._+\-&#])(@#?[a-zA-Z0-9](?:[a-zA-Z0-9._-]*[a-zA-Z0-9_-])?|#[1-9]\d*\b)/g;

export function computeSupersededByMap(messages: RoomMessage[]): Map<number, number> {
  const supersededBy = new Map<number, number>();
  for (const entry of messages) {
    if (entry.supersedesSequence != null && entry.supersedesSequence > 0) {
      const existingReplacement = supersededBy.get(entry.supersedesSequence);
      if (existingReplacement == null || entry.seq > existingReplacement) {
        supersededBy.set(entry.supersedesSequence, entry.seq);
      }
    }
  }
  return supersededBy;
}

export function resolveActiveSequence(
  sequenceNumber: number,
  supersededBy: ReadonlyMap<number, number>,
): number {
  let currentSequence = sequenceNumber;
  const visitedSequences = new Set<number>();
  while (supersededBy.has(currentSequence) && !visitedSequences.has(currentSequence)) {
    visitedSequences.add(currentSequence);
    currentSequence = supersededBy.get(currentSequence)!;
  }
  return currentSequence;
}

export function computeAnsweredByMap(
  messages: RoomMessage[],
  supersededBy: ReadonlyMap<number, number>,
): Map<number, number> {
  const answeredBy = new Map<number, number>();
  for (const entry of messages) {
    if (
      entry.kind === "answer" &&
      entry.replyToSequence != null &&
      entry.seq > entry.replyToSequence
    ) {
      const effectiveAnswerSequence = resolveActiveSequence(entry.seq, supersededBy);
      const previousAnswerSequence = answeredBy.get(entry.replyToSequence);
      if (
        previousAnswerSequence == null ||
        effectiveAnswerSequence > previousAnswerSequence
      ) {
        answeredBy.set(entry.replyToSequence, effectiveAnswerSequence);
      }
    }
  }
  return answeredBy;
}

export function formatRoomAuthor(author: RoomAuthor): string {
  if (author.handle) {
    return author.handle.startsWith("@") ? author.handle : `@${author.handle}`;
  }
  if (author.kind === "task") {
    if (author.title && author.taskId) {
      return `${author.title} · ${shortId(author.taskId)}`;
    }
    return author.title || shortId(author.taskId) || shortId(author.runId) || "task";
  }
  if (author.kind === "orchestrator") {
    return author.clientId ? `orchestrator · ${author.clientId}` : "orchestrator";
  }
  if (author.kind === "operator") {
    return author.operatorId ? `operator · ${author.operatorId}` : "operator";
  }
  return author.kind || "agent";
}

function normalizeChannel(channel?: string): string {
  const trimmed = channel?.trim() ?? "";
  return trimmed || "main";
}

function renderRoomBody(
  body: string,
  onSelectSequence: (sequence: number) => void,
): ReactNode[] {
  const nodes: ReactNode[] = [];
  let cursor = 0;
  let tokenKey = 0;

  INLINE_TOKEN_PATTERN.lastIndex = 0;
  let match = INLINE_TOKEN_PATTERN.exec(body);
  while (match !== null) {
    const prefix = match[1] ?? "";
    const token = match[2] ?? "";
    const tokenStart = match.index + prefix.length;

    if (tokenStart > cursor) {
      nodes.push(body.slice(cursor, tokenStart));
    }

    if (token.startsWith("@")) {
      nodes.push(
        <span key={`mention-${tokenKey}`} className="room-mention">
          {token}
        </span>,
      );
    } else if (token.startsWith("#")) {
      const sequenceNumber = Number.parseInt(token.slice(1), 10);
      if (Number.isFinite(sequenceNumber) && sequenceNumber > 0) {
        nodes.push(
          <button
            key={`seq-${tokenKey}`}
            type="button"
            className="room-inline-seq"
            onClick={() => onSelectSequence(sequenceNumber)}
            title={`Jump to room entry #${sequenceNumber}`}
          >
            {token}
          </button>,
        );
      } else {
        nodes.push(token);
      }
    } else {
      nodes.push(token);
    }

    tokenKey += 1;
    cursor = tokenStart + token.length;
    match = INLINE_TOKEN_PATTERN.exec(body);
  }

  if (cursor < body.length) {
    nodes.push(body.slice(cursor));
  }
  return nodes;
}

export interface BlackboardRoomProps {
  threadId: string;
  roomHead?: ThreadRoomHead;
  messages: RoomMessage[];
  artifacts: Artifact[];
  onReload: () => void;
  onDownloadArtifact?: (name: string, path: string) => void;
  onMessagePosted?: (message: RoomMessage) => void;
  title?: string;
  emptyTitle?: string;
  emptySub?: string;
  anchorBasePath?: string;
  showNudgeControls?: boolean;
  compactPresence?: boolean;
  showKindFilter?: boolean;
  showPresenceToggle?: boolean;
  showChannelSelector?: boolean;
  availableChannels?: string[];
  composerPlaceholder?: string;
  composerSubmitLabel?: string;
  liveNotice?: string | null;
  autoScrollOnNewMessages?: boolean;
}

export function BlackboardRoom({
  threadId,
  roomHead,
  messages,
  artifacts,
  onReload,
  onDownloadArtifact,
  onMessagePosted,
  title = "Blackboard room",
  emptyTitle = "No blackboard entries yet",
  emptySub = "Post contracts, decisions, findings, questions, or operator guidance for tasks in this thread.",
  anchorBasePath,
  showNudgeControls = true,
  compactPresence = false,
  showKindFilter = false,
  showPresenceToggle = false,
  showChannelSelector = false,
  availableChannels,
  composerPlaceholder = "Write to the blackboard room… Reference @handle or #seq (⌘/Ctrl+Enter to send)",
  composerSubmitLabel = "Post to room",
  liveNotice = null,
  autoScrollOnNewMessages = false,
}: BlackboardRoomProps) {
  const [selectedChannel, setSelectedChannel] = useState<string>(ALL_CHANNELS_VALUE);
  const [selectedKind, setSelectedKind] = useState<string>(ALL_KINDS_VALUE);
  const [showPresence, setShowPresence] = useState<boolean>(true);
  const [composerChannel, setComposerChannel] = useState<string>("main");
  const [useCustomChannel, setUseCustomChannel] = useState<boolean>(false);
  const [customChannel, setCustomChannel] = useState<string>("");
  const [kind, setKind] = useState<RoomMessageKind>("guidance");
  const [topic, setTopic] = useState<string>("");
  const [body, setBody] = useState<string>("");
  const [nudgeActiveTasks, setNudgeActiveTasks] = useState<boolean>(false);
  const [replyToSequence, setReplyToSequence] = useState<number | null>(null);
  const [supersedesSequence, setSupersedesSequence] = useState<number | null>(null);
  const [submittingMessage, setSubmittingMessage] = useState<boolean>(false);
  const [composerError, setComposerError] = useState<string | null>(null);
  const [nudgingAll, setNudgingAll] = useState<boolean>(false);
  const composerTextareaRef = useRef<HTMLTextAreaElement | null>(null);
  const feedRef = useRef<HTMLDivElement | null>(null);
  const stickToBottomRef = useRef<boolean>(true);
  const lastSeenSequenceRef = useRef<number>(0);
  const pendingPostKeyRef = useRef<{ signature: string; key: string } | null>(null);

  const resolvedAnchorBasePath = anchorBasePath ?? `/thread/${encodeURIComponent(threadId)}`;

  const supersededBy = useMemo(() => computeSupersededByMap(messages), [messages]);
  const answeredBy = useMemo(
    () => computeAnsweredByMap(messages, supersededBy),
    [messages, supersededBy],
  );

  const artifactById = useMemo(() => {
    const lookup = new Map<string, Artifact>();
    for (const artifact of artifacts) {
      lookup.set(artifact.id, artifact);
    }
    return lookup;
  }, [artifacts]);

  const channels = useMemo(() => {
    const discovered = new Set<string>();
    if (availableChannels) {
      discovered.add("main");
      for (const channelName of availableChannels) {
        const normalized = normalizeChannel(channelName);
        discovered.add(normalized);
      }
    }
    for (const entry of messages) {
      discovered.add(normalizeChannel(entry.channel));
    }
    if (selectedChannel !== ALL_CHANNELS_VALUE) {
      discovered.add(selectedChannel);
    }
    const list = Array.from(discovered);
    if (!availableChannels && !showChannelSelector) {
      return list;
    }
    return list.sort((left, right) => {
      if (left === "main") return -1;
      if (right === "main") return 1;
      return left.localeCompare(right);
    });
  }, [availableChannels, messages, selectedChannel, showChannelSelector]);

  const composerChannels = useMemo(() => {
    const known = new Set<string>(["main", ...channels]);
    if (composerChannel && composerChannel !== CUSTOM_CHANNEL_OPTION) {
      known.add(composerChannel);
    }
    return Array.from(known).sort((left, right) => {
      if (left === "main") return -1;
      if (right === "main") return 1;
      return left.localeCompare(right);
    });
  }, [channels, composerChannel]);

  const presenceCount = useMemo(
    () => messages.filter((entry) => entry.kind === "presence").length,
    [messages],
  );

  const visibleMessages = useMemo(() => {
    return messages.filter((entry) => {
      if (
        selectedChannel !== ALL_CHANNELS_VALUE &&
        normalizeChannel(entry.channel) !== selectedChannel
      ) {
        return false;
      }
      if (showPresenceToggle && !showPresence && entry.kind === "presence") {
        return false;
      }
      if (showKindFilter && selectedKind !== ALL_KINDS_VALUE && entry.kind !== selectedKind) {
        return false;
      }
      return true;
    });
  }, [messages, selectedChannel, selectedKind, showKindFilter, showPresence, showPresenceToggle]);

  const hasActiveFilters =
    selectedChannel !== ALL_CHANNELS_VALUE ||
    (showKindFilter && selectedKind !== ALL_KINDS_VALUE) ||
    (showPresenceToggle && !showPresence);

  const headSequence = roomHead?.headSequence ?? messages[messages.length - 1]?.seq ?? 0;
  const canNudgeAll = headSequence > 0 && !nudgingAll;

  useEffect(() => {
    if (!autoScrollOnNewMessages) {
      return;
    }
    const latestSequence = visibleMessages[visibleMessages.length - 1]?.seq ?? 0;
    const feedElement = feedRef.current;
    if (!feedElement) {
      lastSeenSequenceRef.current = latestSequence;
      return;
    }
    const hadPreviousSequence = lastSeenSequenceRef.current > 0;
    const grew = latestSequence > lastSeenSequenceRef.current;
    lastSeenSequenceRef.current = latestSequence;
    if ((!hadPreviousSequence || grew) && stickToBottomRef.current) {
      feedElement.scrollTop = feedElement.scrollHeight;
    }
  }, [autoScrollOnNewMessages, visibleMessages]);

  function handleFeedScroll() {
    const feedElement = feedRef.current;
    if (!feedElement) {
      return;
    }
    const distanceFromBottom =
      feedElement.scrollHeight - feedElement.scrollTop - feedElement.clientHeight;
    stickToBottomRef.current = distanceFromBottom < 48;
  }

  function resetFilters() {
    setSelectedChannel(ALL_CHANNELS_VALUE);
    setSelectedKind(ALL_KINDS_VALUE);
    setShowPresence(true);
  }

  function jumpToSequence(sequenceNumber: number) {
    const anchorId = `room-seq-${sequenceNumber}`;
    const targetMessage = messages.find((entry) => entry.seq === sequenceNumber);
    let filterChanged = false;
    if (targetMessage) {
      if (
        selectedChannel !== ALL_CHANNELS_VALUE &&
        normalizeChannel(targetMessage.channel) !== selectedChannel
      ) {
        setSelectedChannel(ALL_CHANNELS_VALUE);
        filterChanged = true;
      }
      if (showKindFilter && selectedKind !== ALL_KINDS_VALUE && targetMessage.kind !== selectedKind) {
        setSelectedKind(ALL_KINDS_VALUE);
        filterChanged = true;
      }
      if (showPresenceToggle && !showPresence && targetMessage.kind === "presence") {
        setShowPresence(true);
        filterChanged = true;
      }
    }
    if (filterChanged) {
      window.requestAnimationFrame(() => {
        scrollToAnchor(anchorId);
      });
      replaceRouteAnchor(resolvedAnchorBasePath, anchorId);
      return;
    }
    scrollToAnchor(anchorId);
    replaceRouteAnchor(resolvedAnchorBasePath, anchorId);
  }

  function startReply(targetMessage: RoomMessage) {
    setReplyToSequence(targetMessage.seq);
    if (targetMessage.kind === "question") {
      setKind("answer");
    }
    if (showChannelSelector) {
      setUseCustomChannel(false);
      setCustomChannel("");
      setComposerChannel(normalizeChannel(targetMessage.channel));
    }
    if (targetMessage.topic && !topic) {
      setTopic(targetMessage.topic);
    }
    setComposerError(null);
    composerTextareaRef.current?.focus();
  }

  function startSupersede(targetMessage: RoomMessage) {
    setSupersedesSequence(targetMessage.seq);
    const matchingKind = ROOM_MESSAGE_KINDS.find((candidate) => candidate === targetMessage.kind);
    if (matchingKind) {
      setKind(matchingKind);
    }
    if (showChannelSelector) {
      setUseCustomChannel(false);
      setCustomChannel("");
      setComposerChannel(normalizeChannel(targetMessage.channel));
    }
    if (targetMessage.topic && !topic) {
      setTopic(targetMessage.topic);
    }
    setComposerError(null);
    composerTextareaRef.current?.focus();
  }

  async function submitMessage(event?: FormEvent) {
    event?.preventDefault();
    const trimmedBody = body.trim();
    const trimmedTopic = topic.trim();
    if (!trimmedBody || submittingMessage) {
      return;
    }

    const rawChannel = useCustomChannel
      ? customChannel.trim().replace(/^#/, "")
      : composerChannel.trim();
    const targetChannel = showChannelSelector ? rawChannel || "main" : undefined;

    const draftSignature = JSON.stringify([
      threadId,
      targetChannel ?? "",
      kind,
      trimmedTopic,
      trimmedBody,
      replyToSequence,
      supersedesSequence,
      showNudgeControls ? nudgeActiveTasks : false,
    ]);
    if (pendingPostKeyRef.current?.signature !== draftSignature) {
      pendingPostKeyRef.current = {
        signature: draftSignature,
        key: generateIdempotencyKey(),
      };
    }
    const idempotencyKey = pendingPostKeyRef.current.key;

    const payload: PostRoomMessageRequest = {
      idempotencyKey,
      kind,
      channel: targetChannel,
      topic: trimmedTopic || undefined,
      body: trimmedBody,
      replyToSequence: replyToSequence ?? undefined,
      supersedesSequence: supersedesSequence ?? undefined,
      nudge: showNudgeControls && nudgeActiveTasks ? true : undefined,
    };

    setSubmittingMessage(true);
    setComposerError(null);
    try {
      const response = await api<PostRoomMessageResult>(
        `/api/threads/${encodeURIComponent(threadId)}/room/messages`,
        {
          method: "POST",
          body: payload,
        },
      );
      pendingPostKeyRef.current = null;
      setBody("");
      setTopic("");
      setReplyToSequence(null);
      setSupersedesSequence(null);
      if (useCustomChannel && response.message.channel) {
        setUseCustomChannel(false);
        setCustomChannel("");
        setComposerChannel(normalizeChannel(response.message.channel));
      }
      const nudgedSuffix =
        response.nudgedTaskIds.length > 0
          ? ` · nudged ${response.nudgedTaskIds.length} task${response.nudgedTaskIds.length === 1 ? "" : "s"}`
          : "";
      const channelSuffix = showChannelSelector
        ? ` in #${normalizeChannel(response.message.channel)}`
        : "";
      toast(
        `Posted #${response.message.seq} (${response.message.kind}${channelSuffix})${nudgedSuffix}`,
        "ok",
      );
      if (onMessagePosted) {
        onMessagePosted(response.message);
      } else {
        onReload();
      }
    } catch (submitError) {
      if (submitError instanceof AuthError) {
        return;
      }
      const message = submitError instanceof Error ? submitError.message : String(submitError);
      setComposerError(message);
      toast(message, "err");
    } finally {
      setSubmittingMessage(false);
    }
  }

  async function nudgeAllTasks() {
    if (!canNudgeAll) {
      return;
    }
    setNudgingAll(true);
    try {
      const response = await api<NudgeRoomResult>(
        `/api/threads/${encodeURIComponent(threadId)}/room/nudge`,
        {
          method: "POST",
          body: { idempotencyKey: generateIdempotencyKey() },
        },
      );
      const count = response.nudgedTaskIds.length;
      toast(
        count > 0
          ? `Nudged ${count} active task${count === 1 ? "" : "s"} through #${response.requiredSequence}`
          : `Room required sequence set to #${response.requiredSequence} (no active tasks)`,
        "ok",
      );
      onReload();
    } catch (nudgeError) {
      if (nudgeError instanceof AuthError) {
        return;
      }
      toast(nudgeError instanceof Error ? nudgeError.message : String(nudgeError), "err");
    } finally {
      setNudgingAll(false);
    }
  }

  function handleComposerKeyDown(event: KeyboardEvent<HTMLTextAreaElement>) {
    if ((event.metaKey || event.ctrlKey) && event.key === "Enter") {
      event.preventDefault();
      void submitMessage();
    }
  }

  const showFilterBar = showKindFilter || showPresenceToggle || channels.length > 1;

  return (
    <div className="section">
      <SectionHead
        title={title}
        count={hasActiveFilters ? visibleMessages.length : messages.length}
        action={
          <div className="room-head-actions">
            {headSequence > 0 ? (
              <span className="kv">
                <b>head</b> #{headSequence}
              </span>
            ) : null}
            {showNudgeControls ? (
              <button
                type="button"
                className="btn"
                disabled={!canNudgeAll}
                onClick={nudgeAllTasks}
                title={
                  headSequence > 0
                    ? "Require all active tasks in this thread to read through the latest room sequence"
                    : "Post a room message before nudging tasks"
                }
              >
                <BellIcon />
                <span>{nudgingAll ? "Nudging…" : "Nudge all"}</span>
              </button>
            ) : null}
          </div>
        }
      />
      <Card className="room-card">
        {showFilterBar ? (
          <div className="room-channels-bar">
            <div className="room-channel-tabs">
              <button
                type="button"
                className={`room-channel-tab${selectedChannel === ALL_CHANNELS_VALUE ? " active" : ""}`}
                onClick={() => setSelectedChannel(ALL_CHANNELS_VALUE)}
              >
                All channels
              </button>
              {channels.map((channelName) => (
                <button
                  key={channelName}
                  type="button"
                  className={`room-channel-tab${selectedChannel === channelName ? " active" : ""}`}
                  onClick={() => setSelectedChannel(channelName)}
                >
                  #{channelName}
                </button>
              ))}
            </div>
            {showKindFilter || showPresenceToggle ? (
              <div className="room-filter-controls">
                {showKindFilter ? (
                  <label className="room-select-wrap">
                    <span className="sr-only">Filter by kind</span>
                    <select
                      className="room-filter-select"
                      value={selectedKind}
                      onChange={(event) => {
                        const nextKind = event.target.value;
                        setSelectedKind(nextKind);
                        if (nextKind === "presence") {
                          setShowPresence(true);
                        }
                      }}
                      aria-label="Filter by kind"
                    >
                      <option value={ALL_KINDS_VALUE}>All kinds</option>
                      {FILTERABLE_ROOM_KINDS.map((optionKind) => (
                        <option key={optionKind} value={optionKind}>
                          {optionKind}
                        </option>
                      ))}
                    </select>
                  </label>
                ) : null}
                {showPresenceToggle ? (
                  <label className="room-presence-toggle">
                    <input
                      type="checkbox"
                      checked={showPresence}
                      onChange={(event) => {
                        const nextVisible = event.target.checked;
                        setShowPresence(nextVisible);
                        if (!nextVisible && selectedKind === "presence") {
                          setSelectedKind(ALL_KINDS_VALUE);
                        }
                      }}
                    />
                    <span>
                      Presence{presenceCount > 0 ? ` (${presenceCount})` : ""}
                    </span>
                  </label>
                ) : null}
              </div>
            ) : null}
          </div>
        ) : null}

        {liveNotice ? (
          <div className="room-live-notice" role="status">
            <span>{liveNotice}</span>
          </div>
        ) : null}

        {visibleMessages.length === 0 ? (
          <div className="room-empty-wrap">
            {messages.length > 0 && hasActiveFilters ? (
              <Empty
                icon={<ThreadIcon />}
                title="No matching entries"
                sub={
                  <div className="room-empty-filter-sub">
                    <span>No entries match the active channel, kind, or presence filters.</span>
                    <button type="button" className="btn ghost" onClick={resetFilters}>
                      Reset filters
                    </button>
                  </div>
                }
              />
            ) : (
              <Empty icon={<ThreadIcon />} title={emptyTitle} sub={emptySub} />
            )}
          </div>
        ) : (
          <div className="room-feed" ref={feedRef} onScroll={handleFeedScroll}>
            {visibleMessages.map((entry) => {
              if (compactPresence && entry.kind === "presence") {
                const presenceEvent = entry.labels?.event;
                const dotTone =
                  presenceEvent === "join"
                    ? "ok"
                    : presenceEvent === "leave"
                      ? "faint"
                      : "muted";

                return (
                  <div
                    key={entry.id}
                    id={`room-seq-${entry.seq}`}
                    className="room-entry room-presence-entry"
                  >
                    <span className={`dot ${dotTone}`} aria-hidden="true" />
                    <a
                      href={`#${resolvedAnchorBasePath}?anchor=room-seq-${entry.seq}`}
                      className="room-presence-seq"
                      onClick={(event) => {
                        event.preventDefault();
                        jumpToSequence(entry.seq);
                      }}
                      title={`Anchor #room-seq-${entry.seq}`}
                    >
                      #{entry.seq}
                    </a>
                    {entry.pinned && <span className="room-pill">Pinned</span>}
                    <span className="room-presence-text">{entry.body}</span>
                    <span
                      className="room-time room-presence-time"
                      title={fullTime(entry.createdAt)}
                    >
                      {timeAgo(entry.createdAt)}
                    </span>
                  </div>
                );
              }

              const directReplacementSequence = supersededBy.get(entry.seq);
              const isSuperseded = directReplacementSequence != null;
              const replacementSequence = isSuperseded
                ? resolveActiveSequence(entry.seq, supersededBy)
                : undefined;
              const answerSequence =
                entry.kind === "question" ? answeredBy.get(entry.seq) : undefined;
              const entryChannel = entry.channel?.trim();

              return (
                <div
                  key={entry.id}
                  id={`room-seq-${entry.seq}`}
                  className={`room-entry${isSuperseded ? " superseded" : ""}`}
                >
                  <div className="room-entry-head">
                    <a
                      href={`#${resolvedAnchorBasePath}?anchor=room-seq-${entry.seq}`}
                      className="room-seq-badge"
                      onClick={(event) => {
                        event.preventDefault();
                        jumpToSequence(entry.seq);
                      }}
                      title={`Anchor #room-seq-${entry.seq}`}
                    >
                      #{entry.seq}
                    </a>
                    {entry.pinned && <span className="room-pill">Pinned</span>}
                    <span className={`room-kind ${entry.kind}`}>{entry.kind}</span>
                    {entryChannel ? (
                      <span className="room-pill channel">#{entryChannel}</span>
                    ) : null}
                    {entry.topic ? <span className="room-pill topic">{entry.topic}</span> : null}

                    {entry.replyToSequence != null ? (
                      <button
                        type="button"
                        className="room-thread-link"
                        onClick={() => jumpToSequence(entry.replyToSequence!)}
                        title={`In reply to #${entry.replyToSequence}`}
                      >
                        ↳ #{entry.replyToSequence}
                      </button>
                    ) : null}

                    {entry.supersedesSequence != null ? (
                      <button
                        type="button"
                        className="room-thread-link supersedes"
                        onClick={() => jumpToSequence(entry.supersedesSequence!)}
                        title={`Supersedes #${entry.supersedesSequence}`}
                      >
                        supersedes #{entry.supersedesSequence}
                      </button>
                    ) : null}

                    {replacementSequence != null ? (
                      <button
                        type="button"
                        className="room-thread-link superseded-by"
                        onClick={() => jumpToSequence(replacementSequence)}
                        title={`Superseded by #${replacementSequence}`}
                      >
                        superseded by #{replacementSequence}
                      </button>
                    ) : null}

                    {answerSequence != null ? (
                      <button
                        type="button"
                        className="room-thread-link answered"
                        onClick={() => jumpToSequence(answerSequence)}
                        title={`Answered in #${answerSequence}`}
                      >
                        answered in #{answerSequence}
                      </button>
                    ) : null}

                    <span className="room-author">{formatRoomAuthor(entry.author)}</span>
                    <span className="room-time" title={fullTime(entry.createdAt)}>
                      {timeAgo(entry.createdAt)}
                    </span>

                    <div className="room-entry-actions">
                      <button
                        type="button"
                        className="room-action-btn"
                        onClick={() => startReply(entry)}
                        title={`Reply to #${entry.seq}`}
                      >
                        Reply
                      </button>
                      {!isSuperseded && (entry.kind === "decision" || entry.kind === "contract" || entry.kind === "guidance") ? (
                        <button
                          type="button"
                          className="room-action-btn"
                          onClick={() => startSupersede(entry)}
                          title={`Supersede #${entry.seq}`}
                        >
                          Supersede
                        </button>
                      ) : null}
                    </div>
                  </div>

                  <div className="room-entry-body">
                    {renderRoomBody(entry.body, jumpToSequence)}
                  </div>

                  {entry.artifactIds && entry.artifactIds.length > 0 ? (
                    <div className="room-entry-artifacts">
                      {entry.artifactIds.map((artifactId) => {
                        const linkedArtifact = artifactById.get(artifactId);
                        if (!linkedArtifact) {
                          return (
                            <span key={artifactId} className="chip">
                              {shortId(artifactId)}
                            </span>
                          );
                        }
                        return linkedArtifact.uploaded && onDownloadArtifact ? (
                          <button
                            key={artifactId}
                            type="button"
                            className="room-artifact-chip"
                            onClick={() =>
                              onDownloadArtifact(linkedArtifact.name, linkedArtifact.downloadPath)
                            }
                          >
                            <span>{linkedArtifact.name}</span>
                            <span className="muted">{shortId(linkedArtifact.id)}</span>
                          </button>
                        ) : (
                          <span key={artifactId} className="chip">
                            {linkedArtifact.name}
                          </span>
                        );
                      })}
                    </div>
                  ) : null}
                </div>
              );
            })}
          </div>
        )}

        <form className="room-composer" onSubmit={submitMessage}>
          {replyToSequence != null || supersedesSequence != null ? (
            <div className="room-composer-context">
              {replyToSequence != null ? (
                <span className="room-context-pill">
                  <span>Replying to #{replyToSequence}</span>
                  <button
                    type="button"
                    onClick={() => setReplyToSequence(null)}
                    aria-label="Clear reply target"
                  >
                    ×
                  </button>
                </span>
              ) : null}
              {supersedesSequence != null ? (
                <span className="room-context-pill warn">
                  <span>Superseding #{supersedesSequence}</span>
                  <button
                    type="button"
                    onClick={() => setSupersedesSequence(null)}
                    aria-label="Clear supersedes target"
                  >
                    ×
                  </button>
                </span>
              ) : null}
            </div>
          ) : null}

          <div className="room-composer-top">
            {showChannelSelector ? (
              useCustomChannel ? (
                <div className="room-custom-channel">
                  <span className="room-custom-channel-prefix" aria-hidden="true">
                    #
                  </span>
                  <input
                    type="text"
                    className="room-custom-channel-input"
                    placeholder="channel"
                    maxLength={64}
                    value={customChannel}
                    onChange={(event) => {
                      setCustomChannel(event.target.value);
                      setComposerError(null);
                    }}
                    aria-label="Custom message channel"
                  />
                  <button
                    type="button"
                    className="room-custom-channel-clear"
                    onClick={() => {
                      setUseCustomChannel(false);
                      setCustomChannel("");
                      setComposerError(null);
                    }}
                    aria-label="Return to channel selector"
                    title="Choose an existing channel"
                  >
                    ×
                  </button>
                </div>
              ) : (
                <label className="room-select-wrap">
                  <span className="sr-only">Channel</span>
                  <select
                    className="room-select"
                    value={composerChannel}
                    onChange={(event) => {
                      const nextChannel = event.target.value;
                      setComposerError(null);
                      if (nextChannel === CUSTOM_CHANNEL_OPTION) {
                        setUseCustomChannel(true);
                        setCustomChannel("");
                        return;
                      }
                      setComposerChannel(nextChannel);
                    }}
                    aria-label="Message channel"
                  >
                    {composerChannels.map((channelName) => (
                      <option key={channelName} value={channelName}>
                        #{channelName}
                      </option>
                    ))}
                    <option value={CUSTOM_CHANNEL_OPTION}>Other channel…</option>
                  </select>
                </label>
              )
            ) : null}
            <label className="room-select-wrap">
              <span className="sr-only">Kind</span>
              <select
                className="room-select"
                value={kind}
                onChange={(event) => {
                  setKind(event.target.value as RoomMessageKind);
                  setComposerError(null);
                }}
                aria-label="Message kind"
              >
                {ROOM_MESSAGE_KINDS.map((optionKind) => (
                  <option key={optionKind} value={optionKind}>
                    {optionKind}
                  </option>
                ))}
              </select>
            </label>
            <input
              type="text"
              className="room-topic-input"
              placeholder="Topic (optional)"
              maxLength={256}
              value={topic}
              onChange={(event) => {
                setTopic(event.target.value);
                setComposerError(null);
              }}
              aria-label="Message topic"
            />
          </div>

          <textarea
            ref={composerTextareaRef}
            className="room-body-input"
            rows={2}
            placeholder={composerPlaceholder}
            value={body}
            onChange={(event) => {
              setBody(event.target.value);
              setComposerError(null);
            }}
            onKeyDown={handleComposerKeyDown}
            aria-label="Message body"
          />

          {composerError ? (
            <div className="room-composer-error" role="alert">
              {composerError}
            </div>
          ) : null}

          <div className="room-composer-foot">
            {showNudgeControls ? (
              <label className="room-nudge-toggle">
                <input
                  type="checkbox"
                  checked={nudgeActiveTasks}
                  onChange={(event) => setNudgeActiveTasks(event.target.checked)}
                />
                <span>Nudge active tasks</span>
              </label>
            ) : (
              <span className="room-composer-hint">
                Posting as operator · ⌘/Ctrl+Enter to send
              </span>
            )}
            <div className="room-composer-actions">
              <button
                type="submit"
                className="btn primary"
                disabled={submittingMessage || body.trim().length === 0}
              >
                <SendIcon />
                <span>{submittingMessage ? "Posting…" : composerSubmitLabel}</span>
              </button>
            </div>
          </div>
        </form>
      </Card>
    </div>
  );
}
