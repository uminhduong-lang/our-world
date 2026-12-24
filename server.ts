import 'dotenv/config';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import express from 'express';
import { WebSocket, WebSocketServer } from 'ws';
import {
  BUILTIN_TRACKS,
  DEFAULT_PHOTO_FRAMES,
  DEFAULT_TIME_CONFIG,
  DEFAULT_TREE_CONFIG,
  DEFAULT_WEATHER_CONFIG,
  TIME_PRESETS,
  WEATHER_PRESETS,
} from './src/shared/presets.ts';
import {
  generateRoomCode,
  hourToTimePreset,
  isValidRoomCode,
  normalizeRoomCode,
  sanitizeDisplayName,
  validateAudioFileMeta,
  validatePhotoFileMeta,
} from './src/shared/rules.ts';
import type {
  ClientToServerMessage,
  MusicTrack,
  PhotoFrameItem,
  PlayerAnimState,
  PlayerState,
  ServerToClientMessage,
  SharedWorldState,
  TreeConfig,
} from './src/shared/types.ts';
import { DEFAULT_FLAGS, LANDMARKS, WORLD_RADIUS } from './src/shared/worldLayout.ts';

const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = path.resolve(process.cwd(), 'data');
const MEDIA_DIR = path.resolve(DATA_DIR, 'media');
const STORE_PATH = path.resolve(DATA_DIR, 'rooms.json');

fs.mkdirSync(MEDIA_DIR, { recursive: true });

interface RoomRecord {
  state: SharedWorldState;
  tokens: Record<string, string>; // reconnectToken -> playerId
}

interface ClientSession {
  ws: WebSocket;
  playerId: string | null;
  roomCode: string | null;
}

const rooms = new Map<string, RoomRecord>();
const roomSockets = new Map<string, Set<ClientSession>>();

function safeReadStore(): void {
  try {
    if (!fs.existsSync(STORE_PATH)) return;
    const raw = fs.readFileSync(STORE_PATH, 'utf8');
    const parsed = JSON.parse(raw) as Array<{ state: SharedWorldState; tokens: Record<string, string> }>;
    for (const rec of parsed) {
      if (!rec?.state?.roomCode) continue;
      rec.state.flags = { ...DEFAULT_FLAGS, ...rec.state.flags };
      // Reset live connection flags on restart
      for (const p of Object.values(rec.state.players)) {
        p.connected = false;
      }
      rooms.set(rec.state.roomCode, rec);
    }
  } catch (err) {
    console.warn('Could not load saved rooms:', err);
  }
}

let persistTimer: NodeJS.Timeout | null = null;
function schedulePersist(): void {
  if (persistTimer) return;
  persistTimer = setTimeout(() => {
    persistTimer = null;
    try {
      const payload = Array.from(rooms.values()).slice(-64);
      const tmp = `${STORE_PATH}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify(payload, null, 2), 'utf8');
      fs.renameSync(tmp, STORE_PATH);
    } catch (err) {
      console.warn('Could not persist rooms:', err);
    }
  }, 400);
}

safeReadStore();

function createInitialState(roomCode: string): SharedWorldState {
  return {
    roomCode,
    tree: {
      ...DEFAULT_TREE_CONFIG,
      ornamentColors: [...DEFAULT_TREE_CONFIG.ornamentColors],
    },
    weather: { ...DEFAULT_WEATHER_CONFIG },
    time: { ...DEFAULT_TIME_CONFIG },
    photos: DEFAULT_PHOTO_FRAMES.map((p) => ({ ...p })),
    audio: {
      trackId: BUILTIN_TRACKS[0].id,
      isPlaying: false,
      startedAt: Date.now(),
      offsetSec: 0,
      loop: true,
      tracks: BUILTIN_TRACKS.map((t) => ({ ...t })),
    },
    flags: { ...DEFAULT_FLAGS },
    players: {},
    version: 1,
    updatedAt: Date.now(),
  };
}

function send(ws: WebSocket, msg: ServerToClientMessage): void {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

function broadcastRoom(
  roomCode: string,
  msg: ServerToClientMessage,
  exclude?: ClientSession,
): void {
  const peers = roomSockets.get(roomCode);
  if (!peers) return;
  const raw = JSON.stringify(msg);
  for (const s of peers) {
    if (exclude && s === exclude) continue;
    if (s.ws.readyState === WebSocket.OPEN) {
      s.ws.send(raw);
    }
  }
}

function activePlayerCount(state: SharedWorldState): number {
  return Object.values(state.players).filter((p) => p.connected).length;
}

function attachToRoom(session: ClientSession, roomCode: string): void {
  if (session.roomCode && session.roomCode !== roomCode) {
    detachFromRoom(session, true);
  }
  let set = roomSockets.get(roomCode);
  if (!set) {
    set = new Set();
    roomSockets.set(roomCode, set);
  }
  set.add(session);
  session.roomCode = roomCode;
}

function detachFromRoom(session: ClientSession, temporary: boolean): void {
  const { roomCode, playerId } = session;
  if (!roomCode) return;
  const set = roomSockets.get(roomCode);
  if (set) {
    set.delete(session);
    if (set.size === 0) roomSockets.delete(roomCode);
  }
  const rec = rooms.get(roomCode);
  if (rec && playerId && rec.state.players[playerId]) {
    rec.state.players[playerId].connected = false;
    rec.state.players[playerId].updatedAt = Date.now();
    broadcastRoom(
      roomCode,
      { type: 'player:left', playerId, temporary },
      session,
    );
    schedulePersist();
  }
  session.roomCode = null;
  session.playerId = null;
}

function clamp(n: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, n));
}

function sanitizeHex(raw: unknown, fallback: string): string {
  if (typeof raw === 'string' && /^#[0-9a-fA-F]{6}$/.test(raw)) return raw;
  return fallback;
}

function sanitizeSafeUrl(raw: unknown): string | null {
  if (typeof raw !== 'string') return null;
  if (raw.startsWith('/api/media/') && !raw.includes('..')) return raw;
  return null;
}

function hasImageMagicBytes(buf: Buffer, mime: string): boolean {
  if (buf.length < 12) return false;
  if (mime === 'image/jpeg' || mime === 'image/jpg') {
    return buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff;
  }
  if (mime === 'image/png') {
    return buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47;
  }
  if (mime === 'image/webp') {
    return buf.subarray(0, 4).toString('ascii') === 'RIFF' &&
      buf.subarray(8, 12).toString('ascii') === 'WEBP';
  }
  return false;
}

function hasAudioMagicBytes(buf: Buffer, ext: string): boolean {
  if (buf.length < 12) return false;
  const ascii4 = buf.subarray(0, 4).toString('ascii');
  if (ext === 'wav') return ascii4 === 'RIFF' && buf.subarray(8, 12).toString('ascii') === 'WAVE';
  if (ext === 'ogg') return ascii4 === 'OggS';
  if (ext === 'mp3') {
    return ascii4.startsWith('ID3') || (buf[0] === 0xff && (buf[1] & 0xe0) === 0xe0);
  }
  if (ext === 'm4a') {
    return buf.subarray(4, 8).toString('ascii') === 'ftyp';
  }
  return false;
}

function sanitizeTreePatch(current: TreeConfig, patch: Partial<TreeConfig>): TreeConfig {
  const next: TreeConfig = {
    ...current,
    ornamentColors: [...current.ornamentColors],
  };
  const validPresets = ['classic', 'gold', 'ice', 'candy', 'pink', 'rainbow'];
  const validLightColors = ['warm', 'gold', 'ice', 'pink', 'red', 'green', 'rainbow', 'multi'];
  const validAnims = ['twinkle', 'sequence', 'cycle', 'wave', 'pulse', 'cascade', 'rhythm'];
  const validToppers = ['star', 'angel', 'snowflake', 'moon'];
  const validStyles = ['round', 'teardrop', 'bell', 'gem'];

  if (patch.preset && validPresets.includes(patch.preset)) next.preset = patch.preset;
  if (Array.isArray(patch.ornamentColors) && patch.ornamentColors.length > 0) {
    next.ornamentColors = patch.ornamentColors
      .slice(0, 6)
      .map((c, i) => sanitizeHex(c, current.ornamentColors[i % current.ornamentColors.length] || '#e6c16c'));
  }
  if (patch.ornamentStyle && validStyles.includes(patch.ornamentStyle)) next.ornamentStyle = patch.ornamentStyle;
  if (typeof patch.ornamentCount === 'number') next.ornamentCount = Math.round(clamp(patch.ornamentCount, 24, 160));
  if (typeof patch.ribbonEnabled === 'boolean') next.ribbonEnabled = patch.ribbonEnabled;
  if (patch.ribbonColor) next.ribbonColor = sanitizeHex(patch.ribbonColor, current.ribbonColor);
  if (typeof patch.giftCount === 'number') next.giftCount = Math.round(clamp(patch.giftCount, 0, 20));
  if (patch.topper && validToppers.includes(patch.topper)) next.topper = patch.topper;
  if (patch.lightColor && validLightColors.includes(patch.lightColor)) next.lightColor = patch.lightColor;
  if (patch.lightAnim && validAnims.includes(patch.lightAnim)) next.lightAnim = patch.lightAnim;
  if (typeof patch.brightness === 'number') next.brightness = clamp(patch.brightness, 0.3, 1.8);
  if (typeof patch.lightIntensity === 'number') next.lightIntensity = clamp(patch.lightIntensity, 0.2, 2.0);
  if (typeof patch.animSpeed === 'number') next.animSpeed = clamp(patch.animSpeed, 0.2, 2.5);
  if (typeof patch.lightDensity === 'number') next.lightDensity = clamp(patch.lightDensity, 0.3, 1.0);
  if (typeof patch.twinkleFreq === 'number') next.twinkleFreq = clamp(patch.twinkleFreq, 0.3, 2.5);
  if (typeof patch.glowIntensity === 'number') next.glowIntensity = clamp(patch.glowIntensity, 0.2, 2.0);
  return next;
}

const VALID_ANIMS: PlayerAnimState[] = [
  'idle',
  'walk',
  'run',
  'jump',
  'land',
  'wave',
  'celebrate',
  'sit',
  'interact',
];

function handleMessage(session: ClientSession, raw: string): void {
  let msg: ClientToServerMessage;
  try {
    msg = JSON.parse(raw) as ClientToServerMessage;
  } catch {
    send(session.ws, {
      type: 'room:error',
      code: 'BAD_MESSAGE',
      message: 'Dữ liệu kết nối không hợp lệ.',
    });
    return;
  }

  if (!msg || typeof msg.type !== 'string') return;

  if (msg.type === 'ping') {
    send(session.ws, { type: 'pong', serverTime: Date.now() });
    return;
  }

  if (msg.type === 'room:create') {
    let roomCode = generateRoomCode(6);
    while (rooms.has(roomCode)) roomCode = generateRoomCode(6);
    const rec: RoomRecord = {
      state: createInitialState(roomCode),
      tokens: {},
    };
    const playerId = crypto.randomUUID().slice(0, 12);
    const token = crypto.randomBytes(18).toString('hex');
    const player: PlayerState = {
      id: playerId,
      name: sanitizeDisplayName(msg.name, 'Bạn 1'),
      style: 'crimson',
      x: LANDMARKS.spawn.x,
      y: 0,
      z: LANDMARKS.spawn.z,
      yaw: LANDMARKS.spawn.yaw,
      anim: 'idle',
      connected: true,
      isHost: true,
      updatedAt: Date.now(),
    };
    rec.state.players[playerId] = player;
    rec.tokens[token] = playerId;
    rooms.set(roomCode, rec);
    session.playerId = playerId;
    attachToRoom(session, roomCode);
    schedulePersist();

    send(session.ws, {
      type: 'room:joined',
      roomCode,
      playerId,
      reconnectToken: token,
      state: rec.state,
    });
    return;
  }

  if (msg.type === 'room:join') {
    const code = normalizeRoomCode(msg.roomCode || '');
    if (!isValidRoomCode(code)) {
      send(session.ws, {
        type: 'room:error',
        code: 'INVALID_CODE',
        message: 'Mã phòng chưa đúng định dạng.',
      });
      return;
    }
    const rec = rooms.get(code);
    if (!rec) {
      send(session.ws, {
        type: 'room:error',
        code: 'ROOM_NOT_FOUND',
        message: 'Không tìm thấy phòng với mã này.',
      });
      return;
    }

    // Reconnect check
    if (msg.reconnectToken && rec.tokens[msg.reconnectToken]) {
      const existingId = rec.tokens[msg.reconnectToken];
      const existing = rec.state.players[existingId];
      if (existing) {
        existing.connected = true;
        existing.name = sanitizeDisplayName(msg.name, existing.name);
        existing.updatedAt = Date.now();
        session.playerId = existingId;
        attachToRoom(session, code);
        schedulePersist();

        send(session.ws, {
          type: 'room:joined',
          roomCode: code,
          playerId: existingId,
          reconnectToken: msg.reconnectToken,
          state: rec.state,
        });
        broadcastRoom(code, { type: 'player:joined', player: existing }, session);
        return;
      }
    }

    // Enforce strict 2-player maximum
    if (activePlayerCount(rec.state) >= 2) {
      send(session.ws, {
        type: 'room:error',
        code: 'ROOM_FULL',
        message: 'Phòng này đã đủ 2 người.',
      });
      return;
    }

    const activeStyles = Object.values(rec.state.players)
      .filter((p) => p.connected)
      .map((p) => p.style);
    const chosenStyle = activeStyles.includes('crimson') ? 'ice' : 'crimson';
    const playerId = crypto.randomUUID().slice(0, 12);
    const token = crypto.randomBytes(18).toString('hex');
    const offset = activeStyles.length > 0 ? 1.5 : 0;

    const player: PlayerState = {
      id: playerId,
      name: sanitizeDisplayName(msg.name, 'Bạn 2'),
      style: chosenStyle,
      x: LANDMARKS.spawn.x + offset,
      y: 0,
      z: LANDMARKS.spawn.z,
      yaw: LANDMARKS.spawn.yaw,
      anim: 'idle',
      connected: true,
      isHost: activeStyles.length === 0,
      updatedAt: Date.now(),
    };
    rec.state.players[playerId] = player;
    rec.tokens[token] = playerId;
    session.playerId = playerId;
    attachToRoom(session, code);
    schedulePersist();

    send(session.ws, {
      type: 'room:joined',
      roomCode: code,
      playerId,
      reconnectToken: token,
      state: rec.state,
    });
    broadcastRoom(code, { type: 'player:joined', player }, session);
    return;
  }

  if (msg.type === 'room:leave') {
    detachFromRoom(session, false);
    return;
  }

  // Subsequent messages require an active room
  if (!session.roomCode || !session.playerId) return;
  const rec = rooms.get(session.roomCode);
  if (!rec) return;
  const state = rec.state;

  if (msg.type === 'player:move') {
    const p = state.players[session.playerId];
    if (!p) return;
    p.x = clamp(Number(msg.x) || 0, -WORLD_RADIUS, WORLD_RADIUS);
    p.y = clamp(Number(msg.y) || 0, -2, 16);
    p.z = clamp(Number(msg.z) || 0, -WORLD_RADIUS, WORLD_RADIUS);
    p.yaw = Number.isFinite(msg.yaw) ? msg.yaw : p.yaw;
    p.anim = VALID_ANIMS.includes(msg.anim) ? msg.anim : 'idle';
    p.updatedAt = Date.now();
    broadcastRoom(session.roomCode, { type: 'player:moved', player: p }, session);
    return;
  }

  if (msg.type === 'player:emote') {
    const p = state.players[session.playerId];
    if (!p) return;
    if (['wave', 'celebrate', 'sit', 'interact'].includes(msg.anim)) {
      p.anim = msg.anim;
      p.updatedAt = Date.now();
      broadcastRoom(session.roomCode, { type: 'player:moved', player: p }, session);
    }
    return;
  }

  if (msg.type === 'tree:update') {
    state.tree = sanitizeTreePatch(state.tree, msg.patch || {});
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'tree:updated',
      tree: state.tree,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'weather:update') {
    const patch = msg.patch || {};
    if (patch.preset && WEATHER_PRESETS[patch.preset]) {
      const preset = WEATHER_PRESETS[patch.preset];
      state.weather = {
        preset: patch.preset,
        snowLevel: patch.snowLevel ?? preset.snowLevel,
        windLevel: patch.windLevel ?? preset.windLevel,
        fogLevel: patch.fogLevel ?? preset.fogLevel,
      };
    } else {
      if (patch.snowLevel && ['light', 'medium', 'heavy', 'blizzard'].includes(patch.snowLevel)) {
        state.weather.snowLevel = patch.snowLevel;
      }
      if (patch.windLevel && ['calm', 'gentle', 'strong'].includes(patch.windLevel)) {
        state.weather.windLevel = patch.windLevel;
      }
      if (patch.fogLevel && ['light', 'dense', 'night'].includes(patch.fogLevel)) {
        state.weather.fogLevel = patch.fogLevel;
      }
    }
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'weather:updated',
      weather: state.weather,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'time:update') {
    const patch = msg.patch || {};
    if (patch.preset) {
      const found = TIME_PRESETS.find((t) => t.id === patch.preset);
      if (found) {
        state.time.preset = found.id;
        state.time.hour = found.hour;
      }
    }
    if (typeof patch.hour === 'number' && Number.isFinite(patch.hour)) {
      state.time.hour = ((patch.hour % 24) + 24) % 24;
      state.time.preset = hourToTimePreset(state.time.hour);
    }
    if (typeof patch.autoCycle === 'boolean') state.time.autoCycle = patch.autoCycle;
    if (typeof patch.paused === 'boolean') state.time.paused = patch.paused;
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'time:updated',
      time: state.time,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'flags:toggle') {
    if (!Object.prototype.hasOwnProperty.call(DEFAULT_FLAGS, msg.key)) return;
    state.flags[msg.key] =
      typeof msg.value === 'boolean' ? msg.value : !state.flags[msg.key];
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'flags:updated',
      flags: state.flags,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'photo:add') {
    if (state.photos.length >= 12) return;
    const item = msg.item;
    if (!item) return;
    const validStyles = ['wood', 'gold', 'silver', 'white', 'glow', 'christmas'];
    const validSizes = ['small', 'medium', 'large'];
    const usedSlots = new Set(state.photos.map((p) => p.slotIndex));
    let slotIndex = typeof item.slotIndex === 'number' ? Math.floor(clamp(item.slotIndex, 0, 5)) : 0;
    if (usedSlots.has(slotIndex)) {
      for (let i = 0; i < 6; i++) {
        if (!usedSlots.has(i)) {
          slotIndex = i;
          break;
        }
      }
    }
    const created: PhotoFrameItem = {
      id: `frame-${crypto.randomUUID().slice(0, 8)}`,
      title: sanitizeDisplayName(item.title || 'Kỷ niệm', 'Kỷ niệm'),
      caption: String(item.caption || '').replace(/[<>]/g, '').trim().slice(0, 140),
      frameStyle: validStyles.includes(item.frameStyle) ? item.frameStyle : 'gold',
      size: validSizes.includes(item.size) ? item.size : 'medium',
      slotIndex,
      imageUrl: sanitizeSafeUrl(item.imageUrl),
      artSeed: Math.floor(Math.random() * 1000) + 1,
      uploadedBy: state.players[session.playerId]?.name || '2A',
      updatedAt: Date.now(),
    };
    // Avoid duplicates when updating slot
    state.photos.push(created);
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'photos:updated',
      photos: state.photos,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'photo:update') {
    const idx = state.photos.findIndex((p) => p.id === msg.id);
    if (idx < 0) return;
    const cur = state.photos[idx];
    const patch = msg.patch || {};
    const validStyles = ['wood', 'gold', 'silver', 'white', 'glow', 'christmas'];
    const validSizes = ['small', 'medium', 'large'];
    state.photos[idx] = {
      ...cur,
      title: patch.title !== undefined ? sanitizeDisplayName(patch.title, cur.title) : cur.title,
      caption:
        patch.caption !== undefined
          ? String(patch.caption).replace(/[<>]/g, '').trim().slice(0, 140)
          : cur.caption,
      frameStyle:
        patch.frameStyle && validStyles.includes(patch.frameStyle)
          ? patch.frameStyle
          : cur.frameStyle,
      size: patch.size && validSizes.includes(patch.size) ? patch.size : cur.size,
      slotIndex:
        typeof patch.slotIndex === 'number'
          ? Math.floor(clamp(patch.slotIndex, 0, 5))
          : cur.slotIndex,
      imageUrl:
        patch.imageUrl !== undefined ? sanitizeSafeUrl(patch.imageUrl) : cur.imageUrl,
      updatedAt: Date.now(),
    };
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'photos:updated',
      photos: state.photos,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'photo:delete') {
    const prevLen = state.photos.length;
    state.photos = state.photos.filter((p) => p.id !== msg.id);
    if (state.photos.length === prevLen) return;
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'photos:updated',
      photos: state.photos,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'audio:control') {
    const now = Date.now();
    const audio = state.audio;
    const track = audio.tracks.find((t) => t.id === (msg.trackId || audio.trackId));
    const currentPos = audio.isPlaying
      ? audio.offsetSec + Math.max(0, (now - audio.startedAt) / 1000)
      : audio.offsetSec;

    if (msg.action === 'play') {
      audio.isPlaying = true;
      audio.startedAt = now;
      audio.offsetSec = track && audio.offsetSec >= track.durationSec ? 0 : audio.offsetSec;
    } else if (msg.action === 'pause') {
      audio.isPlaying = false;
      audio.offsetSec = track ? currentPos % Math.max(1, track.durationSec) : currentPos;
      audio.startedAt = now;
    } else if (msg.action === 'stop') {
      audio.isPlaying = false;
      audio.offsetSec = 0;
      audio.startedAt = now;
    } else if (msg.action === 'seek') {
      audio.offsetSec = Math.max(0, Number(msg.offsetSec) || 0);
      audio.startedAt = now;
    } else if (msg.action === 'select' && track) {
      audio.trackId = track.id;
      audio.offsetSec = 0;
      audio.startedAt = now;
      audio.isPlaying = true;
    } else if (msg.action === 'loop') {
      audio.loop = typeof msg.loop === 'boolean' ? msg.loop : !audio.loop;
    }

    state.version++;
    state.updatedAt = now;
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'audio:updated',
      audio: state.audio,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'audio:addTrack') {
    const tr = msg.track as MusicTrack;
    if (!tr || !tr.url) return;
    const safeUrl = sanitizeSafeUrl(tr.url);
    if (!safeUrl) return;
    if (state.audio.tracks.some((t) => t.url === safeUrl)) return;
    const created: MusicTrack = {
      id: `trk-${crypto.randomUUID().slice(0, 8)}`,
      title: sanitizeDisplayName(tr.title || 'Bản nhạc', 'Bản nhạc'),
      artist: state.players[session.playerId]?.name || '2A',
      source: 'upload',
      url: safeUrl,
      durationSec: clamp(Number(tr.durationSec) || 180, 5, 1800),
      uploadedBy: state.players[session.playerId]?.name || '2A',
    };
    state.audio.tracks.push(created);
    state.audio.trackId = created.id;
    state.audio.offsetSec = 0;
    state.audio.startedAt = Date.now();
    state.audio.isPlaying = true;
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'audio:updated',
      audio: state.audio,
      version: state.version,
    });
    return;
  }

  if (msg.type === 'audio:removeTrack') {
    const idx = state.audio.tracks.findIndex(
      (t) => t.id === msg.trackId && t.source === 'upload',
    );
    if (idx < 0) return;
    const removed = state.audio.tracks[idx];
    state.audio.tracks.splice(idx, 1);
    if (state.audio.trackId === removed.id) {
      state.audio.trackId = BUILTIN_TRACKS[0].id;
      state.audio.isPlaying = false;
      state.audio.offsetSec = 0;
      state.audio.startedAt = Date.now();
    }
    state.version++;
    state.updatedAt = Date.now();
    schedulePersist();
    broadcastRoom(session.roomCode, {
      type: 'audio:updated',
      audio: state.audio,
      version: state.version,
    });
  }
}

async function startServer(): Promise<void> {
  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);

  // Security headers
  app.use((_req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    next();
  });

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
  });

  // Photo upload endpoint (raw binary body, strict type + magic byte + size checks)
  app.post(
    '/api/upload/photo',
    express.raw({ type: ['image/jpeg', 'image/jpg', 'image/png', 'image/webp'], limit: '8mb' }),
    (req, res) => {
      const mime = String(req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
      const buf = req.body as Buffer;
      if (!Buffer.isBuffer(buf)) {
        res.status(400).json({ error: 'Dữ liệu ảnh không hợp lệ.' });
        return;
      }
      const check = validatePhotoFileMeta(mime, buf.length);
      if (!check.ok) {
        res.status(400).json({ error: check.error });
        return;
      }
      if (!hasImageMagicBytes(buf, mime)) {
        res.status(400).json({ error: 'Nội dung tệp không phải ảnh hợp lệ.' });
        return;
      }
      const extMap: Record<string, string> = {
        'image/jpeg': 'jpg',
        'image/jpg': 'jpg',
        'image/png': 'png',
        'image/webp': 'webp',
      };
      const ext = extMap[mime] || 'jpg';
      const filename = `img-${crypto.randomUUID()}.${ext}`;
      const target = path.resolve(MEDIA_DIR, filename);
      if (!target.startsWith(MEDIA_DIR + path.sep)) {
        res.status(400).json({ error: 'Tên tệp không hợp lệ.' });
        return;
      }
      fs.writeFileSync(target, buf);
      res.json({ url: `/api/media/${filename}`, mime, size: buf.length });
    },
  );

  // Music upload endpoint (raw binary body, strict extension + magic byte + size checks)
  app.post(
    '/api/upload/music',
    express.raw({ type: ['audio/*', 'application/octet-stream'], limit: '20mb' }),
    (req, res) => {
      const rawName = decodeURIComponent(String(req.headers['x-file-name'] || 'track.mp3'));
      const mime = String(req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
      const buf = req.body as Buffer;
      if (!Buffer.isBuffer(buf)) {
        res.status(400).json({ error: 'Dữ liệu nhạc không hợp lệ.' });
        return;
      }
      const check = validateAudioFileMeta(mime, rawName, buf.length);
      if (!check.ok) {
        res.status(400).json({ error: check.error });
        return;
      }
      const ext = rawName.toLowerCase().split('.').pop() || 'mp3';
      if (!hasAudioMagicBytes(buf, ext)) {
        res.status(400).json({ error: 'Nội dung tệp không phải âm thanh hợp lệ.' });
        return;
      }
      const filename = `aud-${crypto.randomUUID()}.${ext}`;
      const target = path.resolve(MEDIA_DIR, filename);
      if (!target.startsWith(MEDIA_DIR + path.sep)) {
        res.status(400).json({ error: 'Tên tệp không hợp lệ.' });
        return;
      }
      fs.writeFileSync(target, buf);
      const baseTitle = path.basename(rawName, path.extname(rawName)).slice(0, 48);
      res.json({
        url: `/api/media/${filename}`,
        title: sanitizeDisplayName(baseTitle, 'Bản nhạc'),
        size: buf.length,
      });
    },
  );

  // Safe confined media serving
  app.get('/api/media/:file', (req, res) => {
    const file = path.basename(req.params.file || '');
    if (!/^(img|aud)-[0-9a-f-]+\.(jpg|png|webp|mp3|wav|ogg|m4a)$/i.test(file)) {
      res.status(404).end();
      return;
    }
    const target = path.resolve(MEDIA_DIR, file);
    if (!target.startsWith(MEDIA_DIR + path.sep) || !fs.existsSync(target)) {
      res.status(404).end();
      return;
    }
    res.sendFile(target);
  });

  // Mount Vite in development or static dist in production
  if (process.env.NODE_ENV === 'production') {
    const distDir = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  } else {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  }

  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 32 * 1024 });

  wss.on('connection', (ws) => {
    const session: ClientSession = { ws, playerId: null, roomCode: null };
    ws.on('message', (data) => {
      handleMessage(session, String(data));
    });
    ws.on('close', () => {
      detachFromRoom(session, true);
    });
    ws.on('error', () => {
      detachFromRoom(session, true);
    });
  });

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`OUR WORLD listening on http://localhost:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
