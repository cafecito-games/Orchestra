import { useEffect, useMemo, useRef } from "react";
import { api } from "../api";
import { BlackboardRoom } from "../components/BlackboardRoom";
import { LobbyIcon } from "../components/Icons";
import {
  Badge,
  Card,
  Empty,
  ErrorCard,
  LoadingCard,
  SectionHead,
} from "../components/ui";
import { fullTime, timeAgo } from "../format";
import {
  navigate,
  scrollToAnchor,
  useLive,
  useLiveRoom,
  usePolledFetch,
  useRoute,
} from "../hooks";
import type { AgentMailbox, Artifact, ListMailboxesResult } from "../types";

const LOBBY_THREAD_ID = "lobby";
const EMPTY_ARTIFACTS: Artifact[] = [];

export function isLobbyMemberMailbox(mailbox: AgentMailbox): boolean {
  return mailbox.kind === "mcp-session" || mailbox.kind === "instance";
}

function memberStatusRank(status: string): number {
  switch (status) {
    case "online":
      return 0;
    case "busy":
      return 1;
    case "idle":
      return 2;
    case "offline":
      return 3;
    case "released":
      return 4;
    default:
      return 5;
  }
}

function memberDotTone(status: string): string {
  switch (status) {
    case "online":
      return "ok";
    case "busy":
      return "warn";
    case "idle":
      return "info";
    case "offline":
    case "released":
      return "faint";
    default:
      return "muted";
  }
}

export function sortLobbyMembers(mailboxes: AgentMailbox[]): AgentMailbox[] {
  return mailboxes
    .filter(isLobbyMemberMailbox)
    .sort(
      (left, right) =>
        memberStatusRank(left.status) - memberStatusRank(right.status) ||
        left.address.localeCompare(right.address),
    );
}

export function Lobby() {
  const { live, pollMs, refreshNonce } = useLive();
  const route = useRoute();
  const lastScrolledAnchorRef = useRef<string>("");

  const mailboxesState = usePolledFetch<ListMailboxesResult>(
    () => api<ListMailboxesResult>("/api/mail/agents"),
    [refreshNonce],
    pollMs,
  );

  const roomState = useLiveRoom(LOBBY_THREAD_ID, {
    live,
    refreshNonce,
    onPresenceChange: mailboxesState.reload,
  });

  const members = useMemo(
    () => sortLobbyMembers(mailboxesState.data?.mailboxes ?? []),
    [mailboxesState.data],
  );

  const onlineCount = useMemo(
    () => members.filter((member) => member.status === "online").length,
    [members],
  );

  const availableChannels = useMemo(() => {
    const channelSet = new Set<string>(["main"]);
    for (const member of members) {
      for (const channelName of member.channels ?? []) {
        const trimmed = channelName.trim();
        if (trimmed) {
          channelSet.add(trimmed);
        }
      }
    }
    return Array.from(channelSet);
  }, [members]);

  useEffect(() => {
    const targetAnchor = route.anchor;
    if (!targetAnchor || !roomState.loaded) {
      return;
    }
    if (lastScrolledAnchorRef.current === targetAnchor) {
      return;
    }
    const animationFrame = window.requestAnimationFrame(() => {
      if (scrollToAnchor(targetAnchor)) {
        lastScrolledAnchorRef.current = targetAnchor;
      }
    });
    return () => window.cancelAnimationFrame(animationFrame);
  }, [route.anchor, roomState.loaded, roomState.messages.length]);

  if (roomState.error && !roomState.loaded) {
    return <ErrorCard message={roomState.error} />;
  }
  if (!roomState.loaded) {
    return <LoadingCard />;
  }

  const roomNoticeError = roomState.error ?? roomState.liveError;
  const liveNotice = roomNoticeError
    ? live
      ? `Live updates interrupted: ${roomNoticeError}. Retrying…`
      : `Refresh failed: ${roomNoticeError}`
    : null;

  return (
    <div className="lobby-layout">
      <div className="lobby-feed-pane">
        <BlackboardRoom
          threadId={LOBBY_THREAD_ID}
          roomHead={roomState.roomHead}
          messages={roomState.messages}
          artifacts={EMPTY_ARTIFACTS}
          onReload={roomState.reload}
          onMessagePosted={roomState.appendMessage}
          title="Live feed"
          emptyTitle="No lobby entries yet"
          emptySub="Connected agents appear here as they join, share status, or post to the room."
          anchorBasePath="/lobby"
          showNudgeControls={false}
          compactPresence
          showKindFilter
          showPresenceToggle
          showChannelSelector
          availableChannels={availableChannels}
          composerPlaceholder="Write to the lobby… Reference @handle or #seq (⌘/Ctrl+Enter to send)"
          composerSubmitLabel="Post to lobby"
          liveNotice={liveNotice}
          autoScrollOnNewMessages
        />
      </div>

      <aside className="lobby-roster-pane">
        <div className="section">
          <SectionHead
            title="Roster"
            count={members.length}
            action={
              members.length > 0 ? (
                <span className="kv">
                  <b>online</b> {onlineCount}
                </span>
              ) : undefined
            }
          />
          {mailboxesState.error && !mailboxesState.data ? (
            <ErrorCard message={mailboxesState.error} />
          ) : !mailboxesState.data ? (
            <LoadingCard />
          ) : (
            <Card className="lobby-roster-card">
              {mailboxesState.error ? (
                <div className="room-live-notice" role="status">
                  <span>Roster refresh failed: {mailboxesState.error}</span>
                </div>
              ) : null}
              {members.length === 0 ? (
                <Empty
                  icon={<LobbyIcon />}
                  title="No lobby members"
                  sub="Interactive MCP sessions and resident instances appear here as they connect."
                />
              ) : (
                <div className="lobby-roster-list">
                  {members.map((member) => (
                    <LobbyMemberRow key={member.id} member={member} />
                  ))}
                </div>
              )}
            </Card>
          )}
        </div>
      </aside>
    </div>
  );
}

function LobbyMemberRow({ member }: { member: AgentMailbox }) {
  const isOffline = member.status === "offline" || member.status === "released";
  const channels = member.channels?.filter((channelName) => channelName.trim().length > 0) ?? [];
  const lastActivityAt = member.lastSeenAt || member.updatedAt;

  return (
    <div className={`lobby-member${isOffline ? " offline" : ""}`}>
      <div className="lobby-member-head">
        <span className={`dot ${memberDotTone(member.status)}`} aria-hidden="true" />
        <button
          type="button"
          className="lobby-member-address mono"
          onClick={() => navigate(`/mail/${encodeURIComponent(member.address)}`)}
          title={`Open mailbox ${member.address}`}
        >
          {member.address}
        </button>
        <Badge status={member.status} />
      </div>

      {member.summary ? (
        <div className="lobby-member-summary">{member.summary}</div>
      ) : null}

      <div className="lobby-member-meta">
        {member.harness ? (
          <span className="kv">
            <b>harness</b> {member.harness}
          </span>
        ) : null}
        {member.repository ? (
          <span className="kv">
            <b>repo</b> {member.repository}
          </span>
        ) : null}
        {member.branch ? (
          <span className="kv">
            <b>branch</b> {member.branch}
          </span>
        ) : null}
        {!member.harness && !member.repository && !member.branch ? (
          <span className="kv">
            <b>kind</b> {member.kind}
          </span>
        ) : null}
        {lastActivityAt ? (
          <span className="kv lobby-member-seen" title={fullTime(lastActivityAt)}>
            {timeAgo(lastActivityAt)}
          </span>
        ) : null}
      </div>

      {channels.length > 0 ? (
        <div className="lobby-member-channels chips">
          {channels.map((channelName) => (
            <span key={channelName} className="chip">
              #{channelName}
            </span>
          ))}
        </div>
      ) : null}
    </div>
  );
}
