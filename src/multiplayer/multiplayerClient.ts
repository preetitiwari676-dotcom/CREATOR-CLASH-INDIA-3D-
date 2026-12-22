import {
  ArenaId,
  FighterId,
  OnlineActionType,
  OnlineMatchInfo,
  OnlineReactionId,
  OnlineRole,
  OnlineStateSync,
} from '../types/game';
import { WebRtcFirestoreRoom, WebRtcRoomCallbacks } from './webrtcSignaling';

export type OnlineConnectionState = 'idle' | 'connecting' | 'connected' | 'error';
export type OnlineTransportMode = 'ws' | 'http' | 'p2p' | null;

export interface MultiplayerEvents {
  onStatusChange?: (connected: boolean, state?: OnlineConnectionState, transport?: OnlineTransportMode) => void;
  onRoomHosted?: (code: string) => void;
  onRoomError?: (message: string) => void;
  onMatchmakingWaiting?: () => void;
  onMatchmakingCancelled?: () => void;
  onMatchStart?: (info: OnlineMatchInfo) => void;
  onRematchStart?: (info: OnlineMatchInfo) => void;
  onOpponentRematchReady?: () => void;
  onOpponentLeft?: (message: string) => void;
  onRemoteInput?: (input: { x: number; jump: boolean; block: boolean }) => void;
  onRemoteAction?: (action: OnlineActionType) => void;
  onRemoteReaction?: (reaction: OnlineReactionId, fromRole: OnlineRole) => void;
  onStateSync?: (state: OnlineStateSync) => void;
}

class MultiplayerClient {
  private ws: WebSocket | null = null;
  private httpClientId: string | null = null;
  private httpActive = false;
  private httpPollAbort: AbortController | null = null;
  private connectPromise: Promise<boolean> | null = null;
  private events: MultiplayerEvents = {};
  private pingTimer: number | null = null;
  private pendingQueue: Array<Record<string, unknown>> = [];
  private intentionalClose = false;
  private reconnectAttempts = 0;
  private p2pRoom = new WebRtcFirestoreRoom();
  private p2pSessionActive = false;
  private p2pMatchInfo: OnlineMatchInfo | null = null;
  private p2pRematchLocal = false;
  private p2pRematchRemote = false;

  public setEvents(events: MultiplayerEvents): void {
    this.events = events;
  }

  public isConnected(): boolean {
    if (this.p2pRoom.isOpen()) return true;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) return true;
    return this.httpActive && this.httpClientId !== null;
  }

  public getTransport(): OnlineTransportMode {
    if (this.p2pRoom.isOpen() || this.p2pSessionActive) return 'p2p';
    if (this.ws && this.ws.readyState === WebSocket.OPEN) return 'ws';
    if (this.httpActive && this.httpClientId) return 'http';
    return null;
  }

  private buildP2pCallbacks(): WebRtcRoomCallbacks {
    return {
      onOpen: (info) => {
        this.p2pSessionActive = true;
        this.p2pMatchInfo = info;
        this.p2pRematchLocal = false;
        this.p2pRematchRemote = false;
        this.emitStatus('connected', 'p2p');
        this.events.onMatchStart?.(info);
      },
      onMessage: (msg) => {
        switch (msg.type) {
          case 'input':
            this.events.onRemoteInput?.({
              x: typeof msg.x === 'number' ? msg.x : 0,
              jump: Boolean(msg.jump),
              block: Boolean(msg.block),
            });
            break;
          case 'action':
            if (
              msg.action === 'punch' ||
              msg.action === 'kick' ||
              msg.action === 'grab' ||
              msg.action === 'super'
            ) {
              this.events.onRemoteAction?.(msg.action);
            }
            break;
          case 'state_sync':
            if (msg.state && typeof msg.state === 'object') {
              this.events.onStateSync?.(msg.state as OnlineStateSync);
            }
            break;
          case 'rematch':
            this.p2pRematchRemote = true;
            this.events.onOpponentRematchReady?.();
            if (this.p2pRematchLocal && this.p2pMatchInfo) {
              this.p2pRematchLocal = false;
              this.p2pRematchRemote = false;
              this.p2pRoom.send({ type: 'rematch_start' });
              this.events.onRematchStart?.(this.p2pMatchInfo);
            }
            break;
          case 'rematch_start':
            if (this.p2pMatchInfo) {
              this.p2pRematchLocal = false;
              this.p2pRematchRemote = false;
              this.events.onRematchStart?.(this.p2pMatchInfo);
            }
            break;
          case 'reaction':
            if (
              msg.reaction === 'gg' ||
              msg.reaction === 'nice_kick' ||
              msg.reaction === 'one_more' ||
              msg.reaction === 'wow'
            ) {
              const fromRole: OnlineRole = this.p2pMatchInfo?.role === 'host' ? 'guest' : 'host';
              this.events.onRemoteReaction?.(msg.reaction, fromRole);
            }
            break;
          case 'leave_room':
            this.p2pSessionActive = false;
            this.p2pMatchInfo = null;
            this.p2pRematchLocal = false;
            this.p2pRematchRemote = false;
            this.p2pRoom.cleanup(true);
            this.events.onOpponentLeft?.('Opponent left the match.');
            break;
        }
      },
      onClose: (reason) => {
        const hadMatch = this.p2pMatchInfo !== null;
        this.p2pSessionActive = false;
        this.p2pMatchInfo = null;
        this.p2pRematchLocal = false;
        this.p2pRematchRemote = false;
        this.emitStatus('idle', null);
        if (hadMatch) {
          this.events.onOpponentLeft?.(reason);
        } else {
          this.events.onRoomError?.(reason);
        }
      },
      onError: (message) => {
        this.p2pSessionActive = false;
        this.p2pMatchInfo = null;
        this.emitStatus('idle', null);
        this.events.onRoomError?.(message);
      },
    };
  }

  private resetP2p(markClosed: boolean): void {
    this.p2pSessionActive = false;
    this.p2pMatchInfo = null;
    this.p2pRematchLocal = false;
    this.p2pRematchRemote = false;
    this.p2pRoom.cleanup(markClosed);
  }

  private emitStatus(state: OnlineConnectionState, transport: OnlineTransportMode): void {
    this.events.onStatusChange?.(state === 'connected', state, transport);
  }

  private getWsUrl(): string {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    return `${proto}//${window.location.host}/ws`;
  }

  private connectWs(timeoutMs = 6000): Promise<boolean> {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      return Promise.resolve(true);
    }

    return new Promise((resolve) => {
      let settled = false;
      let timer: number | null = null;

      const finish = (ok: boolean) => {
        if (settled) return;
        settled = true;
        if (timer !== null) {
          window.clearTimeout(timer);
          timer = null;
        }
        resolve(ok);
      };

      try {
        const ws = new WebSocket(this.getWsUrl());
        this.ws = ws;

        timer = window.setTimeout(() => {
          try {
            ws.close();
          } catch {
            // ignore
          }
          if (this.ws === ws) this.ws = null;
          finish(false);
        }, timeoutMs);

        ws.onopen = () => {
          if (settled) {
            try {
              ws.close();
            } catch {
              // ignore
            }
            return;
          }
          this.reconnectAttempts = 0;
          this.stopHttpTransport();
          this.emitStatus('connected', 'ws');
          this.flushPendingQueue();
          if (this.pingTimer !== null) window.clearInterval(this.pingTimer);
          this.pingTimer = window.setInterval(() => {
            if (this.ws && this.ws.readyState === WebSocket.OPEN) {
              this.ws.send(JSON.stringify({ type: 'ping' }));
            }
          }, 15000);
          finish(true);
        };

        ws.onmessage = (ev) => {
          try {
            const msg = JSON.parse(String(ev.data)) as Record<string, unknown>;
            this.handleMessage(msg);
          } catch {
            // ignore malformed message
          }
        };

        ws.onclose = () => {
          if (this.pingTimer !== null) {
            window.clearInterval(this.pingTimer);
            this.pingTimer = null;
          }
          if (this.ws === ws) {
            this.ws = null;
          }
          if (!settled) {
            finish(false);
            return;
          }
          if (!this.httpActive && !this.intentionalClose && !this.p2pSessionActive) {
            if (this.reconnectAttempts < 1) {
              this.reconnectAttempts += 1;
              this.emitStatus('connecting', null);
              window.setTimeout(() => {
                if (!this.intentionalClose && !this.isConnected() && !this.p2pSessionActive) {
                  void this.connect(true);
                }
              }, 350);
              return;
            }
            this.emitStatus('error', null);
            this.events.onRoomError?.('Disconnected from server. Tap Retry to reconnect.');
          }
        };

        ws.onerror = () => {
          if (this.ws === ws) {
            try {
              ws.close();
            } catch {
              // ignore
            }
            this.ws = null;
          }
          finish(false);
        };
      } catch {
        this.ws = null;
        finish(false);
      }
    });
  }

  private async connectHttpFallback(): Promise<boolean> {
    try {
      const controller = new AbortController();
      const timeout = window.setTimeout(() => controller.abort(), 7000);
      const res = await fetch('/api/online/session', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        credentials: 'same-origin',
        cache: 'no-store',
        signal: controller.signal,
      });
      window.clearTimeout(timeout);
      if (!res.ok) return false;
      const contentType = res.headers.get('content-type') || '';
      if (!contentType.includes('application/json')) return false;
      const data = (await res.json()) as { clientId?: string };
      if (!data.clientId) return false;

      this.reconnectAttempts = 0;
      this.httpClientId = data.clientId;
      this.httpActive = true;
      this.emitStatus('connected', 'http');
      this.flushPendingQueue();
      void this.runHttpPollLoop(data.clientId);
      return true;
    } catch {
      return false;
    }
  }

  private async runHttpPollLoop(clientId: string): Promise<void> {
    while (this.httpActive && this.httpClientId === clientId && !this.intentionalClose) {
      const controller = new AbortController();
      this.httpPollAbort = controller;
      try {
        const res = await fetch(`/api/online/poll?clientId=${encodeURIComponent(clientId)}`, {
          credentials: 'same-origin',
          cache: 'no-store',
          signal: controller.signal,
        });
        if (res.status === 404 || res.status === 410) {
          this.stopHttpTransport();
          this.emitStatus('error', null);
          if (!this.intentionalClose) {
            this.events.onRoomError?.('Session expired. Tap Retry to reconnect.');
          }
          return;
        }
        if (res.ok) {
          const contentType = res.headers.get('content-type') || '';
          if (contentType.includes('application/json')) {
            const data = (await res.json()) as { messages?: Record<string, unknown>[] };
            if (Array.isArray(data.messages)) {
              for (const msg of data.messages) {
                this.handleMessage(msg);
              }
            }
          }
        } else {
          await new Promise((r) => window.setTimeout(r, 250));
        }
      } catch {
        if (!this.httpActive || controller.signal.aborted) return;
        await new Promise((r) => window.setTimeout(r, 350));
      }
    }
  }

  private stopHttpTransport(): void {
    this.httpActive = false;
    this.httpClientId = null;
    if (this.httpPollAbort) {
      this.httpPollAbort.abort();
      this.httpPollAbort = null;
    }
  }

  private flushPendingQueue(): void {
    if (!this.isConnected()) return;
    const queued = this.pendingQueue.splice(0, this.pendingQueue.length);
    for (const payload of queued) {
      this.sendNow(payload);
    }
  }

  public connect(silentOnFailure = false): Promise<boolean> {
    if (this.isConnected()) {
      this.emitStatus('connected', this.getTransport());
      return Promise.resolve(true);
    }
    if (this.p2pSessionActive) {
      this.emitStatus('connected', 'p2p');
      return Promise.resolve(true);
    }
    if (this.connectPromise) {
      return this.connectPromise;
    }

    this.intentionalClose = false;
    this.emitStatus('connecting', null);
    this.connectPromise = (async () => {
      try {
        const wsOk = await this.connectWs(5000);
        if (wsOk) return true;
        const httpOk = await this.connectHttpFallback();
        if (httpOk) return true;
        if (this.p2pSessionActive) {
          this.emitStatus('connected', 'p2p');
          return true;
        }
        this.pendingQueue = [];
        if (silentOnFailure) {
          this.emitStatus('idle', null);
        } else {
          this.emitStatus('error', null);
          this.events.onRoomError?.('Unable to reach multiplayer server. Check internet and tap Retry.');
        }
        return false;
      } finally {
        this.connectPromise = null;
      }
    })();

    return this.connectPromise;
  }

  public reconnect(): Promise<boolean> {
    this.reconnectAttempts = 0;
    this.stopHttpTransport();
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
    this.connectPromise = null;
    return this.connect();
  }

  private handleMessage(msg: Record<string, unknown>): void {
    switch (msg.type) {
      case 'room_hosted':
        if (typeof msg.code === 'string') this.events.onRoomHosted?.(msg.code);
        break;
      case 'room_error':
        this.events.onRoomError?.(
          typeof msg.message === 'string' ? msg.message : 'Unable to join room.'
        );
        break;
      case 'matchmaking_waiting':
        this.events.onMatchmakingWaiting?.();
        break;
      case 'matchmaking_cancelled':
        this.events.onMatchmakingCancelled?.();
        break;
      case 'match_start':
        this.events.onMatchStart?.({
          role: msg.role === 'guest' ? 'guest' : 'host',
          roomCode: String(msg.roomCode || ''),
          arenaId: (msg.arenaId as ArenaId) || 'mumbai_rooftop',
          p1FighterId: (msg.p1FighterId as FighterId) || 'sourav_joshi',
          p2FighterId: (msg.p2FighterId as FighterId) || 'gamerfleet',
        });
        break;
      case 'rematch_start':
        this.events.onRematchStart?.({
          role: msg.role === 'guest' ? 'guest' : 'host',
          roomCode: String(msg.roomCode || ''),
          arenaId: (msg.arenaId as ArenaId) || 'mumbai_rooftop',
          p1FighterId: (msg.p1FighterId as FighterId) || 'sourav_joshi',
          p2FighterId: (msg.p2FighterId as FighterId) || 'gamerfleet',
        });
        break;
      case 'opponent_rematch_ready':
        this.events.onOpponentRematchReady?.();
        break;
      case 'opponent_left':
        this.events.onOpponentLeft?.(
          typeof msg.message === 'string' ? msg.message : 'Opponent left the match.'
        );
        break;
      case 'remote_input':
        this.events.onRemoteInput?.({
          x: typeof msg.x === 'number' ? msg.x : 0,
          jump: Boolean(msg.jump),
          block: Boolean(msg.block),
        });
        break;
      case 'remote_action':
        if (
          msg.action === 'punch' ||
          msg.action === 'kick' ||
          msg.action === 'grab' ||
          msg.action === 'super'
        ) {
          this.events.onRemoteAction?.(msg.action);
        }
        break;
      case 'remote_reaction':
        if (
          msg.reaction === 'gg' ||
          msg.reaction === 'nice_kick' ||
          msg.reaction === 'one_more' ||
          msg.reaction === 'wow'
        ) {
          this.events.onRemoteReaction?.(
            msg.reaction,
            msg.fromRole === 'host' ? 'host' : 'guest'
          );
        }
        break;
      case 'state_sync':
        if (msg.state && typeof msg.state === 'object') {
          this.events.onStateSync?.(msg.state as OnlineStateSync);
        }
        break;
    }
  }

  private sendNow(payload: Record<string, unknown>): void {
    if (this.p2pRoom.isOpen()) {
      this.p2pRoom.send(payload);
      return;
    }
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(payload));
      return;
    }
    if (this.httpActive && this.httpClientId) {
      void fetch('/api/online/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        credentials: 'same-origin',
        cache: 'no-store',
        body: JSON.stringify({ clientId: this.httpClientId, message: payload }),
      }).catch(() => {
        if (payload.type === 'host_room' || payload.type === 'join_room' || payload.type === 'find_match') {
          this.events.onRoomError?.('Unable to send request to server. Tap Retry to reconnect.');
        }
      });
    }
  }

  private send(payload: Record<string, unknown>, dedupeLobby = false): void {
    if (this.isConnected()) {
      this.sendNow(payload);
      return;
    }
    if (dedupeLobby) {
      this.pendingQueue = this.pendingQueue.filter(
        (m) => m.type !== 'host_room' && m.type !== 'join_room' && m.type !== 'find_match'
      );
    }
    this.pendingQueue.push(payload);
    void this.connect(false);
  }

  public hostRoom(fighterId: FighterId, arenaId: ArenaId): void {
    this.resetP2p(true);
    this.emitStatus('connecting', 'p2p');
    void this.p2pRoom.host(fighterId, arenaId, this.buildP2pCallbacks()).then((code) => {
      if (code) {
        this.p2pSessionActive = true;
        this.emitStatus('connected', 'p2p');
        this.events.onRoomHosted?.(code);
        return;
      }
      // Fallback to server WebSocket / HTTP relay if Firestore P2P cannot start
      this.p2pSessionActive = false;
      this.send({ type: 'host_room', fighterId, arenaId }, true);
    });
  }

  public joinRoom(code: string, fighterId: FighterId): void {
    const cleanCode = code.trim().toUpperCase();
    this.resetP2p(true);
    this.emitStatus('connecting', 'p2p');
    void this.p2pRoom.join(cleanCode, fighterId, this.buildP2pCallbacks()).then((result) => {
      if (result === 'ok') {
        this.p2pSessionActive = true;
        return;
      }
      if (result === 'full') {
        this.p2pSessionActive = false;
        this.emitStatus('idle', null);
        this.events.onRoomError?.(`Room "${cleanCode}" is already full.`);
        return;
      }
      // If WS/HTTP server is already connected, try joining a server-hosted room too
      if (this.ws?.readyState === WebSocket.OPEN || (this.httpActive && this.httpClientId)) {
        this.p2pSessionActive = false;
        this.sendNow({ type: 'join_room', code: cleanCode, fighterId });
        return;
      }
      this.p2pSessionActive = false;
      this.emitStatus('idle', null);
      if (result === 'not_found') {
        this.events.onRoomError?.(`Room "${cleanCode}" not found. Check the 5-letter code and ask the host to keep the room open.`);
        return;
      }
      this.send({ type: 'join_room', code: cleanCode, fighterId }, true);
    });
  }

  public findMatch(fighterId: FighterId, arenaId: ArenaId): void {
    this.resetP2p(true);
    this.send({ type: 'find_match', fighterId, arenaId }, true);
  }

  public cancelFind(): void {
    if (this.ws?.readyState === WebSocket.OPEN || (this.httpActive && this.httpClientId)) {
      this.sendNow({ type: 'cancel_find' });
    } else {
      this.pendingQueue = this.pendingQueue.filter((m) => m.type !== 'find_match');
    }
  }

  public leaveRoom(): void {
    if (this.p2pRoom.isOpen()) {
      this.p2pRoom.send({ type: 'leave_room' });
    }
    if (this.p2pSessionActive || this.p2pMatchInfo) {
      this.resetP2p(true);
      return;
    }
    if (this.isConnected()) {
      this.sendNow({ type: 'leave_room' });
    } else {
      this.pendingQueue = this.pendingQueue.filter(
        (m) => m.type !== 'host_room' && m.type !== 'join_room'
      );
    }
  }

  public sendInput(input: { x: number; jump: boolean; block: boolean }): void {
    if (this.isConnected()) {
      this.sendNow({ type: 'input', ...input });
    }
  }

  public sendAction(action: OnlineActionType): void {
    if (this.isConnected()) {
      this.sendNow({ type: 'action', action });
    }
  }

  public sendReaction(reaction: OnlineReactionId): void {
    if (this.isConnected()) {
      this.sendNow({ type: 'reaction', reaction });
    }
  }

  public sendStateSync(state: OnlineStateSync): void {
    if (this.isConnected()) {
      this.sendNow({ type: 'state_sync', state });
    }
  }

  public requestRematch(): void {
    if (this.p2pRoom.isOpen() && this.p2pMatchInfo) {
      this.p2pRematchLocal = true;
      this.p2pRoom.send({ type: 'rematch' });
      if (this.p2pRematchRemote) {
        this.p2pRematchLocal = false;
        this.p2pRematchRemote = false;
        this.p2pRoom.send({ type: 'rematch_start' });
        this.events.onRematchStart?.(this.p2pMatchInfo);
      }
      return;
    }
    if (this.isConnected()) {
      this.sendNow({ type: 'rematch' });
    }
  }

  public disconnect(): void {
    this.intentionalClose = true;
    this.pendingQueue = [];
    this.resetP2p(true);
    this.stopHttpTransport();
    if (this.pingTimer !== null) {
      window.clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
    this.emitStatus('idle', null);
  }
}

export const multiplayerClient = new MultiplayerClient();
