const PIECE_SET_STORAGE_KEY = 'chess-miniapp-piece-set';
const DEFAULT_PIECE_SET = 'modern';
const PIECE_SETS = {
  modern: {
    boardScale: 92,
    white: {
      P: 'icone/white2/wp.webp',
      N: 'icone/white2/wn.webp',
      B: 'icone/white2/wb.webp',
      R: 'icone/white2/wr.webp',
      Q: 'icone/white2/wq.webp',
      K: 'icone/white2/wk.webp'
    },
    black: {
      p: 'icone/black2/bp.webp',
      n: 'icone/black2/bn.webp',
      b: 'icone/black2/bb.webp',
      r: 'icone/black2/br.webp',
      q: 'icone/black2/bq.webp',
      k: 'icone/black2/bk.webp'
    }
  },
  classic: {
    boardScale: 160,
    white: {
      P: 'icone/white/Chess_plt45.svg',
      N: 'icone/white/Chess_nlt45.svg',
      B: 'icone/white/Chess_blt45.svg',
      R: 'icone/white/Chess_rlt45.svg',
      Q: 'icone/white/Chess_qlt45.svg',
      K: 'icone/white/Chess_klt45.svg'
    },
    black: {
      p: 'icone/black/Chess_pdt45.svg',
      n: 'icone/black/Chess_ndt45.svg',
      b: 'icone/black/Chess_bdt45.svg',
      r: 'icone/black/Chess_rdt45.svg',
      q: 'icone/black/Chess_qdt45.svg',
      k: 'icone/black/Chess_kdt45.svg'
    }
  }
};
let activePieceSetName = loadPieceSetPreference();
let WHITE_SVG = PIECE_SETS[activePieceSetName].white;
let BLACK_SVG = PIECE_SETS[activePieceSetName].black;

const SPRITE_URLS = [...new Set(Object.values(PIECE_SETS).flatMap(set => [...Object.values(set.white), ...Object.values(set.black)]))];
const STAR_SPRITES = ['assets/stars/gold-star.svg'];

// Default: empty board while ждем задачу
const START_FEN = '8/8/8/8/8/8/8/8 w - - 0 1';

const tg = window.Telegram?.WebApp;
const API_BASE = "https://elza-hillier-jayde.ngrok-free.dev";
const ANALYTICS_API_BASE = API_BASE || window.CHESS_ANALYTICS_API_BASE || '';

const AUDIO_SOURCES = {
  move: {
    ogg: 'audio/chess-move.ogg',
    mp3: 'audio/chess-move.mp3'
  },
  check: {
    ogg: 'audio/chess-check.ogg',
    mp3: 'audio/chess-check.mp3'
  }
};

function selectAudioFile(sources){
  try {
    const tester = document.createElement('audio');
    if (tester?.canPlayType){
      if (tester.canPlayType('audio/ogg; codecs="vorbis"')){
        return sources.ogg;
      }
      if (tester.canPlayType('audio/mpeg')){
        return sources.mp3;
      }
    }
  } catch (err) {
    console.warn('Не удалось проверить поддержку аудио', err);
  }
  return sources.mp3 || sources.ogg;
}

const AUDIO_FILES = {
  move: selectAudioFile(AUDIO_SOURCES.move),
  check: selectAudioFile(AUDIO_SOURCES.check)
};
const HISTORY_STORAGE_KEY = 'chess-miniapp-history';
const PUZZLE_STORAGE_KEY = 'chess-miniapp-current-puzzle';
const SOUND_STORAGE_KEY = 'chess-miniapp-sound-enabled';
const PALETTE_STORAGE_KEY = 'chess-miniapp-board-palette';
const PIECE_REVEAL_STORAGE_KEY = 'chess-miniapp-piece-reveal-complete';
const PUZZLE_QUOTA_STORAGE_PREFIX = 'chess-miniapp-quota';
const ADMIN_ACCESS_STORAGE_PREFIX = 'chess-miniapp-admin-access';
const RANDOM_PUZZLE_HISTORY_PREFIX = 'chess-miniapp-random-history';
const DAILY_BASE_PUZZLE_LIMIT = 1;
const DAILY_BONUS_PUZZLES = 2;
const DAY_MS = 24 * 60 * 60 * 1000;
const DAILY_RESET_UTC_OFFSET_MS = 4 * 60 * 60 * 1000; // 07:00 Мск = 04:00 UTC
const CHESS_COM_RANDOM_COOLDOWN_MS = 15 * 1000;
const RANDOM_PUZZLE_HISTORY_MAX = 80;
const MOVE_ANIMATION_MIN_MS = 140;
const MOVE_ANIMATION_MAX_MS = 420;
const MOVE_ANIMATION_PX_PER_MS = 1.6;
const HYPERBOLIC_EASE_FACTOR = 3.6;

let flipped = false;
let boardState = fenToBoard(START_FEN);
let activeColor = 'w';
let castlingRights = { w: { K: true, Q: true }, b: { K: true, Q: true } };
let enPassantTarget = '-';

let selectedSquare = null;
let highlightedMoves = [];
let promotionState = null;
let puzzleData = null;
let puzzleMode = false;
let puzzleSolutionMoves = [];
let puzzleMoveIndex = 0;
let puzzleSolved = false;
let puzzleStartFen = null;
let puzzlePlayerColor = null;
let puzzleSolutionTargetFen = null;
let puzzleLoadedAt = 0;
let puzzleLoading = false;
let weeklyPuzzleSet = null;
let moveHistory = [];
let historyStartFen = START_FEN;
let soundEnabled = loadSoundPreference();
let audioContext = null;
let audioBuffers = new Map();
let audioPreloadPromise = null;
let audioUnlockPromise = null;
let puzzleLockedAfterError = false;
let puzzleErrorCount = 0;
let quotaTimerId = null;
let randomPuzzleCooldownTimerId = null;
let analyticsSessionId = null;
let analyticsOpenSent = false;
let analyticsOpenPromise = Promise.resolve(null);
let analyticsMissingInitDataWarned = false;
let cloudStateSaveTimerId = null;
let isApplyingCloudState = false;
let cloudSyncTimerId = null;
let cloudSyncInFlight = false;
let appBootstrapComplete = false;
let latestLocalStateSavedAt = 0;
let lastAppliedCloudStateSavedAt = 0;
let cloudStateIgnoreUntil = 0;
let quotaStateCache = null;
let adminAccessStateCache = null;
let cloudQuotaResetAt = 0;
let spritePreloadPromise = null;
let pendingMoveAnimations = [];
let autoOpponentMoveTimeoutId = null;
let autoOpponentMoveNonce = 0;
let initialPieceRevealPending = shouldRevealPiecesOnLoad();
const boardLoaderReasons = new Set();
const PIECE_APPEAR_DELAY_MS = 35;

function shouldRevealPiecesOnLoad(){
  try {
    return !localStorage.getItem(PIECE_REVEAL_STORAGE_KEY);
  } catch (err) {
    console.warn('Не удалось проверить флаг появления фигур', err);
    return true;
  }
}

function markPiecesRevealComplete(){
  try {
    localStorage.setItem(PIECE_REVEAL_STORAGE_KEY, '1');
  } catch (err) {
    console.warn('Не удалось сохранить флаг появления фигур', err);
  }
}

function getExpectedMoveColor(moveIndex){
  const opponentColor = puzzlePlayerColor === 'w' ? 'b' : 'w';
  return moveIndex % 2 === 0 ? puzzlePlayerColor : opponentColor;
}

const files = ['a','b','c','d','e','f','g','h'];
const ranks = ['8','7','6','5','4','3','2','1'];

const boardEl = document.getElementById('board');
const fenOutEl = document.getElementById('fenOut');
const statusEl = document.getElementById('status');
const promotionOverlay = document.getElementById('promotionOverlay');
const promotionButtons = Array.from(promotionOverlay?.querySelectorAll('.promotion-btn') || []);
const boardWrapperEl = document.querySelector('.board-wrapper');
const boardLoaderEl = document.getElementById('boardLoader');
const filesBottomEl = document.getElementById('filesBottom');
const ranksLeftEl = document.getElementById('ranksLeft');
const puzzleStatusEl = document.getElementById('puzzleStatus');
const puzzleBtn = document.getElementById('puzzleBtn');
const analyzeBtn = document.getElementById('analyzeBtn');
const resetTimerBtn = document.getElementById('resetTimerBtn');
const puzzleTitleEl = document.getElementById('puzzleTitle');
const puzzleUrlEl = document.getElementById('puzzleUrl');
const puzzlePublishEl = document.getElementById('puzzlePublish');
const puzzleFenEl = document.getElementById('puzzleFen');
const puzzlePgnEl = document.getElementById('puzzlePgn');
const puzzleImageEl = document.getElementById('puzzleImage');
const puzzleFeedbackEl = document.getElementById('puzzleFeedback');
const puzzleOverlayEl = document.getElementById('puzzleOverlay');
const puzzleOverlayTitleEl = document.getElementById('puzzleOverlayTitle');
const puzzleOverlaySubtitleEl = document.getElementById('puzzleOverlaySubtitle');
const puzzleOverlayRatingEl = document.getElementById('puzzleOverlayStars');
const puzzleOverlayActionsEl = document.getElementById('puzzleOverlayActions');
const analysisOverlayEl = document.getElementById('analysisOverlay');
const analysisFrameEl = document.getElementById('analysisFrame');
const closeAnalysisBtn = document.getElementById('closeAnalysisBtn');
const settingsDetailsEl = document.querySelector('.floating-settings details');
const openSettingsPageBtn = document.getElementById('openSettingsPage');
const settingsPageOverlayEl = document.getElementById('settingsPageOverlay');
const settingsPageFrameEl = document.getElementById('settingsPageFrame');
const boardTitleEl = document.getElementById('boardTitle');
const bonusPanelEl = document.getElementById('bonusPanel');
const bonusTasksBtn = document.getElementById('bonusTasksBtn');
const doneForTodayBtn = document.getElementById('doneForTodayBtn');

const defaultTheme = {
  bg: '#111',
  panel: 'rgba(255,255,255,.06)',
  border: 'rgba(255,255,255,.12)',
  text: '#fff',
  dark: '#769656',
  light: '#eeeed2'
};
const boardPalettes = {
  default: { dark: '#769656', light: '#eeeed2' },
  coffee: { dark: '#8b5e3c', light: '#d7c9aa' },
  sea: { dark: '#466b8a', light: '#e9ddc5' },
  warm: { dark: '#b83c3c', light: '#f0e7d8' }
};

function updateBoardLoaderVisibility(){
  const shouldShow = boardLoaderReasons.size > 0;
  if (boardWrapperEl){
    boardWrapperEl.classList.toggle('loading', shouldShow);
  }
  if (boardLoaderEl){
    boardLoaderEl.classList.toggle('visible', shouldShow);
    boardLoaderEl.setAttribute('aria-busy', shouldShow ? 'true' : 'false');
  }
}

function showBoardLoader(reason){
  if (!reason) return;
  boardLoaderReasons.add(reason);
  updateBoardLoaderVisibility();
}

function hideBoardLoader(reason){
  if (!reason) return;
  boardLoaderReasons.delete(reason);
  updateBoardLoaderVisibility();
}

function getBoardPalette(name){
  return boardPalettes[name] || boardPalettes.default;
}

function createAudioContext(){
  if (audioContext) return audioContext;
  const AudioContextClass = window.AudioContext || window.webkitAudioContext;
  if (!AudioContextClass) return null;
  audioContext = new AudioContextClass({ latencyHint: 'interactive' });
  return audioContext;
}

async function preloadAudioBuffers(){
  const ctx = createAudioContext();
  if (!ctx) return null;
  if (audioPreloadPromise) return audioPreloadPromise;
  audioPreloadPromise = Promise.all(
    Object.values(AUDIO_FILES).map(async (url) => {
      const response = await fetch(url);
      const arrayBuffer = await response.arrayBuffer();
      const buffer = await ctx.decodeAudioData(arrayBuffer);
      audioBuffers.set(url, buffer);
      return buffer;
    })
  ).catch((err) => {
    console.warn('Не удалось подготовить аудио', err);
    return null;
  });
  return audioPreloadPromise;
}

async function unlockAudioContext(){
  if (audioUnlockPromise) return audioUnlockPromise;
  audioUnlockPromise = (async () => {
    const ctx = createAudioContext();
    if (!ctx) return null;
    if (ctx.state === 'suspended'){
      try{
        await ctx.resume();
      } catch (err) {
        console.warn('Не удалось активировать аудиоконтекст', err);
      }
    }
    await preloadAudioBuffers();
    return ctx;
  })();
  return audioUnlockPromise;
}

function setupAudioUnlock(){
  const handler = () => {
    unlockAudioContext();
  };
  document.addEventListener('pointerdown', handler, { once: true });
  document.addEventListener('touchstart', handler, { once: true });
  document.addEventListener('keydown', handler, { once: true });
}

function preloadImage(url){
  return new Promise((resolve) => {
    let settled = false;
    const timeout = setTimeout(finalize, 3000);
    function finalize(){
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      resolve(url);
    }
    const img = new Image();
    img.decoding = 'async';
    img.loading = 'eager';
    img.onload = finalize;
    img.onerror = finalize;
    img.src = url;
    if (typeof img.decode === 'function'){
      img.decode().then(finalize).catch(finalize);
    }
  });
}

function preloadSprites(){
  if (spritePreloadPromise) return spritePreloadPromise;
  const urls = Array.from(new Set([...SPRITE_URLS, ...STAR_SPRITES]));
  spritePreloadPromise = Promise.all(urls.map(preloadImage)).catch((err) => {
    console.warn('Не удалось предзагрузить спрайты', err);
    return [];
  });
  return spritePreloadPromise;
}

function preventZoom(){
  // Avoid pinch and double-tap zooming inside the Telegram webview.
  document.addEventListener('touchstart', (event) => {
    if (event.touches.length > 1) {
      event.preventDefault();
    }
  }, { passive: false });

  let lastTouchEnd = 0;
  document.addEventListener('touchend', (event) => {
    const now = Date.now();
    if (now - lastTouchEnd <= 350) {
      event.preventDefault();
    }
    lastTouchEnd = now;
  }, { passive: false });

  ['gesturestart', 'gesturechange', 'gestureend'].forEach((type) => {
    document.addEventListener(type, (event) => event.preventDefault());
  });
}

function loadSoundPreference(){
  const stored = localStorage.getItem(SOUND_STORAGE_KEY);
  if (stored === null) return true;
  return stored !== 'false' && stored !== '0';
}

function saveSoundPreference(enabled){
  soundEnabled = !!enabled;
  localStorage.setItem(SOUND_STORAGE_KEY, soundEnabled ? 'true' : 'false');
  scheduleCloudStateSave();
}

function getPieceSet(name){
  return PIECE_SETS[name] || PIECE_SETS[DEFAULT_PIECE_SET];
}

function loadPieceSetPreference(){
  const stored = localStorage.getItem(PIECE_SET_STORAGE_KEY);
  return PIECE_SETS[stored] ? stored : DEFAULT_PIECE_SET;
}

function updateBoardOrientationForPlayer(){
  flipped = puzzlePlayerColor === 'b';
}

function applyPieceSet(name, options = {}){
  const nextName = PIECE_SETS[name] ? name : DEFAULT_PIECE_SET;
  const set = getPieceSet(nextName);
  activePieceSetName = nextName;
  WHITE_SVG = set.white;
  BLACK_SVG = set.black;
  document.documentElement.style.setProperty('--piece-scale-white', `${set.boardScale || 160}%`);
  document.documentElement.style.setProperty('--piece-scale-black', `${set.boardScale || 160}%`);
  if (options.save){
    localStorage.setItem(PIECE_SET_STORAGE_KEY, nextName);
  }
  if (options.render !== false){
    render();
  }
}

function savePieceSetPreference(name){
  const nextName = PIECE_SETS[name] ? name : DEFAULT_PIECE_SET;
  applyPieceSet(nextName, { save: true });
  scheduleCloudStateSave();
}

function loadPalettePreference(){
  const stored = localStorage.getItem(PALETTE_STORAGE_KEY);
  return boardPalettes[stored] ? stored : 'default';
}

function applyBoardPalette(name){
  const palette = getBoardPalette(name);
  const root = document.documentElement;
  root.style.setProperty('--dark', palette.dark);
  root.style.setProperty('--light', palette.light);
}

function getActiveBoardPalette(){
  return getBoardPalette(loadPalettePreference());
}

function getQuotaStorageKey(){
  return `${PUZZLE_QUOTA_STORAGE_PREFIX}:${getTelegramStorageUserId()}`;
}

function getAdminAccessStorageKey(){
  return `${ADMIN_ACCESS_STORAGE_PREFIX}:${getTelegramStorageUserId()}`;
}

function loadAdminAccessState(){
  if (adminAccessStateCache) return adminAccessStateCache;
  try{
    const raw = localStorage.getItem(getAdminAccessStorageKey());
    if (!raw){
      adminAccessStateCache = { unlimitedTasks: false, attemptsLeft: 3, updatedAt: 0 };
      return adminAccessStateCache;
    }
    const parsed = JSON.parse(raw);
    const attempts = Number(parsed?.attemptsLeft);
    adminAccessStateCache = {
      unlimitedTasks: Boolean(parsed?.unlimitedTasks),
      attemptsLeft: Number.isFinite(attempts) ? Math.max(0, Math.min(3, attempts)) : 3,
      updatedAt: Number(parsed?.updatedAt) || 0
    };
    return adminAccessStateCache;
  } catch (_){
    adminAccessStateCache = { unlimitedTasks: false, attemptsLeft: 3, updatedAt: 0 };
    return adminAccessStateCache;
  }
}

function saveAdminAccessState(state){
  const attempts = Number(state?.attemptsLeft);
  const updatedAt = Number(state?.updatedAt);
  const normalized = {
    unlimitedTasks: Boolean(state?.unlimitedTasks),
    attemptsLeft: Number.isFinite(attempts) ? Math.max(0, Math.min(3, attempts)) : 3,
    updatedAt: Number.isFinite(updatedAt) && updatedAt > 0 ? updatedAt : Date.now()
  };
  adminAccessStateCache = normalized;
  try{
    localStorage.setItem(getAdminAccessStorageKey(), JSON.stringify(normalized));
    scheduleCloudStateSave();
  } catch (err){
    console.warn('Could not save admin access state', err);
  }
  return normalized;
}

function isUnlimitedTasksEnabled(){
  return Boolean(loadAdminAccessState()?.unlimitedTasks);
}

function getTelegramStorageUserId(){
  const unsafeId = tg?.initDataUnsafe?.user?.id;
  if (unsafeId) return unsafeId;
  try {
    const params = new URLSearchParams(getTelegramInitData());
    const user = JSON.parse(params.get('user') || '{}');
    return user?.id ?? 'anonymous';
  } catch {
    return 'anonymous';
  }
}

function getPuzzleStorageKey(){
  return `${PUZZLE_STORAGE_KEY}:${getTelegramStorageUserId()}`;
}

function getHistoryStorageKey(){
  return `${HISTORY_STORAGE_KEY}:${getTelegramStorageUserId()}`;
}

function getRandomPuzzleHistoryStorageKey(){
  return `${RANDOM_PUZZLE_HISTORY_PREFIX}:${getTelegramStorageUserId()}`;
}

function loadRecentRandomPuzzleKeys(){
  try{
    const raw = localStorage.getItem(getRandomPuzzleHistoryStorageKey());
    const parsed = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map(item => String(item || '').trim())
      .filter(Boolean)
      .slice(0, RANDOM_PUZZLE_HISTORY_MAX);
  } catch (err){
    console.warn('Could not read random puzzle history', err);
    return [];
  }
}

function saveRecentRandomPuzzleKeys(keys){
  const normalized = Array.from(new Set((Array.isArray(keys) ? keys : [])
    .map(item => String(item || '').trim())
    .filter(Boolean)))
    .slice(0, RANDOM_PUZZLE_HISTORY_MAX);
  try{
    localStorage.setItem(getRandomPuzzleHistoryStorageKey(), JSON.stringify(normalized));
  } catch (err){
    console.warn('Could not save random puzzle history', err);
  }
}

function rememberRandomPuzzleKey(key){
  const normalized = String(key || '').trim();
  if (!normalized) return;
  const existing = loadRecentRandomPuzzleKeys().filter(item => item !== normalized);
  saveRecentRandomPuzzleKeys([normalized, ...existing]);
}

function getCurrentWindowStartMs(){
  const now = Date.now();
  const dayIndex = Math.floor((now - DAILY_RESET_UTC_OFFSET_MS) / DAY_MS);
  return dayIndex * DAY_MS + DAILY_RESET_UTC_OFFSET_MS;
}

function loadQuotaState(){
  if (quotaStateCache) return quotaStateCache;
  try{
    const raw = localStorage.getItem(getQuotaStorageKey());
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object') return null;
    quotaStateCache = {
      windowStart: Number(parsed.windowStart) || 0,
      started: Number(parsed.started) || 0,
      solved: Number(parsed.solved) || 0,
      bonusActivated: Boolean(parsed.bonusActivated),
      dayDone: Boolean(parsed.dayDone),
      bonusUnlocked: Boolean(parsed.bonusUnlocked)
    };
    return quotaStateCache;
  } catch (err){
    console.warn('Не удалось прочитать лимит задач', err);
    return null;
  }
}

function saveQuotaState(state){
  quotaStateCache = state;
  try{
    localStorage.setItem(getQuotaStorageKey(), JSON.stringify(state));
    scheduleCloudStateSave();
  } catch (err){
    console.warn('Не удалось сохранить лимит задач', err);
  }
}

function normalizeQuotaState(){
  const currentWindowStart = getCurrentWindowStartMs();
  const stored = loadQuotaState();
  let state = stored && stored.windowStart ? stored : null;
  let changed = false;
  if (!state || state.windowStart !== currentWindowStart){
    state = {
      windowStart: currentWindowStart,
      started: 0,
      solved: 0,
      bonusActivated: false,
      dayDone: false,
      bonusUnlocked: false
    };
    changed = true;
  }
  if (changed){
    saveQuotaState(state);
  }
  return state;
}

function getQuotaInfo(){
  const state = normalizeQuotaState();
  const unlimited = isUnlimitedTasksEnabled();
  if (unlimited){
    return {
      state,
      blocked: false,
      remaining: 999,
      limit: 999,
      windowEnd: state.windowStart + DAY_MS,
      remainingMs: 0,
      bonusAvailable: false,
      unlimited: true
    };
  }
  const windowEnd = state.windowStart + DAY_MS;
  const bonusLimit = state.bonusActivated ? DAILY_BONUS_PUZZLES : 0;
  const limit = DAILY_BASE_PUZZLE_LIMIT + bonusLimit;
  const remaining = Math.max(0, limit - state.started);
  const blocked = state.dayDone || state.started >= limit;
  const remainingMs = Math.max(0, windowEnd - Date.now());
  const bonusAvailable = (state.bonusUnlocked || state.solved >= DAILY_BASE_PUZZLE_LIMIT) && !state.bonusActivated && !state.dayDone;
  return {
    state,
    blocked,
    remaining,
    limit,
    windowEnd,
    remainingMs,
    bonusAvailable,
    unlimited: false
  };
}

function recordPuzzleStart(){
  const info = getQuotaInfo();
  if (info.unlimited) return true;
  if (info.blocked) return false;
  const updated = {
    windowStart: info.state.windowStart,
    started: info.state.started + 1,
    solved: info.state.solved,
    bonusActivated: info.state.bonusActivated,
    dayDone: info.state.dayDone,
    bonusUnlocked: info.state.bonusUnlocked
  };
  saveQuotaState(updated);
  ensureQuotaTimer();
  return true;
}

function recordPuzzleSolved(){
  const info = getQuotaInfo();
  const updated = {
    ...info.state,
    solved: info.state.solved + 1,
    bonusUnlocked: true
  };
  saveQuotaState(updated);
  ensureQuotaTimer();
  return updated;
}

function activateBonusTasks(){
  const info = getQuotaInfo();
  const updated = {
    ...info.state,
    bonusActivated: true,
    dayDone: false,
    bonusUnlocked: false
  };
  saveQuotaState(updated);
  stopQuotaTimer();
  updatePuzzleStatus();
}

function markDayDone(){
  const info = getQuotaInfo();
  const updated = {
    ...info.state,
    dayDone: true,
    bonusUnlocked: false
  };
  saveQuotaState(updated);
  ensureQuotaTimer();
  updatePuzzleStatus();
}

function formatDuration(ms){
  const totalSeconds = Math.max(0, Math.ceil(ms / 1000));
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  const withLabel = (value, forms) => {
    const rem10 = value % 10;
    const rem100 = value % 100;
    let form = forms[2];
    if (rem10 === 1 && rem100 !== 11) form = forms[0];
    else if (rem10 >= 2 && rem10 <= 4 && (rem100 < 12 || rem100 > 14)) form = forms[1];
    return `${value.toString().padStart(2, '0')} ${form}`;
  };

  const hoursLabel = withLabel(hours, ['час', 'часа', 'часов']);
  const minutesLabel = withLabel(minutes, ['минута', 'минуты', 'минут']);
  const secondsLabel = withLabel(seconds, ['секунда', 'секунды', 'секунд']);

  return `${hoursLabel} ${minutesLabel} ${secondsLabel}`;
}

function getPuzzleKey(data){
  if (!data) return '';
  const directKey = data?.url || data?.id || '';
  if (directKey) return String(directKey).trim();
  return `${data?.fen || ''}|${data?.pgn || ''}|${data?.title || ''}`.trim();
}

function getPuzzleIdentityKeys(data){
  const keys = [getPuzzleKey(data)];
  const position = String(data?.fen || '').trim().split(/\s+/);
  if (position.length >= 2) keys.push(`position:${position[0]} ${position[1]}`);
  return keys.filter(Boolean);
}

function isDuplicatePuzzle(data, blocked){
  return getPuzzleIdentityKeys(data).some(key => blocked.has(key));
}

function preparePuzzle(data){
  if (!data?.fen || !isValidPuzzleFen(data.fen)) throw new Error('В задаче некорректная позиция.');
  const fenTag = (String(data.pgn || '').match(/\[FEN\s+"([^"]+)"\]/i) || [])[1];
  if (fenTag && fenTag.trim().split(/\s+/).slice(0,4).join(' ') !== data.fen.trim().split(/\s+/).slice(0,4).join(' ')){
    throw new Error('Решение не соответствует начальной позиции.');
  }
  const solution = parseSolutionMovesFromPgn(data.pgn || '', data.fen);
  if (solution.error || !solution.moves.length) throw new Error(solution.error || 'В задаче нет решения.');
  return {data, solution};
}

async function fetchChessComRandomPuzzleAvoidingDuplicate(excludeKeys = [], maxAttempts = 7){
  const blocked = new Set(excludeKeys);
  let duplicate = false;
  let lastError = null;
  for (let attempt = 0; attempt <= maxAttempts; attempt += 1){
    const dailyFallback = attempt === maxAttempts;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 5000);
    try {
      const bust = `${Date.now()}_${attempt}`;
      const endpoint = dailyFallback ? 'https://api.chess.com/pub/puzzle' : 'https://api.chess.com/pub/puzzle/random';
      const res = await fetch(`${endpoint}?cb=${encodeURIComponent(bust)}`, {signal:controller.signal, cache:'no-store'});
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      if (isDuplicatePuzzle(data, blocked)){
        duplicate = true;
        continue;
      }
      return preparePuzzle(data);
    } catch (error){
      lastError = error;
      // Avoid a long retry loop when the network or service is unavailable.
      if (attempt >= 1 && !dailyFallback) attempt = maxAttempts - 1;
    } finally {
      clearTimeout(timeout);
    }
  }
  throw new Error(duplicate ? 'Chess.com вернул уже показанную задачу.' : (lastError?.message || 'Задача недоступна.'));
}

function normalizeWeeklyPuzzleSet(raw){
  if (!raw || typeof raw !== 'object') return null;
  const source = Array.isArray(raw.puzzles)
    ? raw.puzzles.filter(item => item && typeof item === 'object' && item.fen)
    : [];
  const seenKeys = new Set();
  const puzzles = source.filter(item => {
    const keys = getPuzzleIdentityKeys(item);
    if (!keys.length || keys.some(key => seenKeys.has(key))) return false;
    keys.forEach(key => seenKeys.add(key));
    return true;
  });
  if (!puzzles.length) return null;
  return {
    weekKey: String(raw.weekKey || ''),
    createdAt: Number(raw.createdAt) || Date.now(),
    puzzles: puzzles.slice(0, 3)
  };
}

function getAssignedPuzzleForCurrentQuota(options = {}){
  const { skipCurrent = false, excludedKeys = new Set() } = options;
  const normalizedSet = normalizeWeeklyPuzzleSet(weeklyPuzzleSet);
  if (!normalizedSet) return null;
  weeklyPuzzleSet = normalizedSet;
  const quota = getQuotaInfo();
  let index = Math.max(0, Number(quota?.state?.started) || 0);
  const blocked = new Set(excludedKeys);
  if (skipCurrent) getPuzzleIdentityKeys(puzzleData).forEach(key => blocked.add(key));
  while (index < normalizedSet.puzzles.length && isDuplicatePuzzle(normalizedSet.puzzles[index], blocked)) index += 1;
  if (index >= normalizedSet.puzzles.length) return null;
  const puzzle = normalizedSet.puzzles[index];
  return puzzle && puzzle.fen ? puzzle : null;
}

function getRandomPuzzleCooldownRemaining(now = Date.now()){
  if (!puzzleSolved || !puzzleLoadedAt) return 0;
  return Math.max(0, CHESS_COM_RANDOM_COOLDOWN_MS - (now - puzzleLoadedAt));
}

function stopRandomPuzzleCooldownTimer(){
  if (randomPuzzleCooldownTimerId){
    clearInterval(randomPuzzleCooldownTimerId);
    randomPuzzleCooldownTimerId = null;
  }
}

function formatRandomPuzzleCooldownMessage(remainingMs){
  const seconds = Math.max(0, Math.ceil(remainingMs / 1000));
  return `Ты решил слишком быстро. Следующая через ${seconds} секунд`;
}

function renderRandomPuzzleCooldown(){
  const remainingMs = getRandomPuzzleCooldownRemaining();
  updatePuzzleFeedback('info', formatRandomPuzzleCooldownMessage(remainingMs), {
    hideIcon: true,
    preserveCooldownTimer: true,
    rowClass: 'cooldown'
  });
  updatePuzzleStatus();
  if (remainingMs <= 0) stopRandomPuzzleCooldownTimer();
}

function showRandomPuzzleCooldown(){
  stopRandomPuzzleCooldownTimer();
  renderRandomPuzzleCooldown();
  if (getRandomPuzzleCooldownRemaining() > 0){
    randomPuzzleCooldownTimerId = setInterval(renderRandomPuzzleCooldown, 1000);
  }
}

function stopQuotaTimer(){
  if (quotaTimerId){
    clearInterval(quotaTimerId);
    quotaTimerId = null;
  }
}

function ensureQuotaTimer(){
  const info = getQuotaInfo();
  if (!info.blocked){
    stopQuotaTimer();
    return;
  }
  if (quotaTimerId) return;
  quotaTimerId = setInterval(() => {
    const current = getQuotaInfo();
    if (!current.blocked){
      stopQuotaTimer();
    }
    updatePuzzleStatus();
  }, 1000);
}

function resetPuzzleQuota(){
  saveQuotaState({
    windowStart: getCurrentWindowStartMs(),
    started: 0,
    solved: 0,
    bonusActivated: false,
    dayDone: false,
    bonusUnlocked: false
  });
  stopQuotaTimer();
  updatePuzzleFeedback('info', 'Дневной таймер сброшен. Можно запросить новую задачу.');
  updatePuzzleStatus();
}

function setPuzzleButtonDisabled(disabled){
  if (!puzzleBtn) return;
  puzzleBtn.disabled = disabled;
  puzzleBtn.style.opacity = disabled ? '0.6' : '1';
}

function applyTelegramTheme(){
  const root = document.documentElement;
  root.style.setProperty('--bg', defaultTheme.bg);
  root.style.setProperty('--panel', defaultTheme.panel);
  root.style.setProperty('--border', defaultTheme.border);
  root.style.setProperty('--text', defaultTheme.text);
  // Keep board colors stable across platforms.
  applyBoardPalette(loadPalettePreference());
}

function updateAppSafeArea(){
  const root = document.documentElement;
  const safeTop = Math.max(
    0,
    Number(tg?.safeAreaInset?.top) || 0,
    Number(tg?.contentSafeAreaInset?.top) || 0
  );
  root.style.setProperty('--tg-safe-area-top', `${safeTop}px`);
}

function bindTelegramEvent(eventName, handler){
  try {
    tg?.onEvent?.(eventName, handler);
  } catch (err) {
    console.warn(`Telegram event ${eventName} is not available`, err);
  }
}

function getTelegramInitData(){
  return tg?.initData || '';
}

function sendAnalytics(path, payload = {}, options = {}){
  const initData = getTelegramInitData();
  if (!initData){
    if (!analyticsMissingInitDataWarned){
      analyticsMissingInitDataWarned = true;
      console.warn('Analytics disabled: Telegram initData is missing. Open the app from Telegram Mini App.');
    }
    return Promise.resolve(null);
  }

  const body = JSON.stringify({
    initData,
    platform: tg?.platform || '',
    userAgent: navigator.userAgent || '',
    ...payload
  });
  const url = `${ANALYTICS_API_BASE}${path}`;

  if (options.beacon && navigator.sendBeacon){
    const blob = new Blob([body], { type: 'application/json' });
    navigator.sendBeacon(url, blob);
    return Promise.resolve(null);
  }

  return fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'ngrok-skip-browser-warning': 'true'
    },
    body,
    keepalive: !!options.beacon
  }).then(async response => {
    if (!response.ok){
      const errorText = await response.text().catch(() => '');
      console.warn(`Analytics request failed: ${response.status} ${path}`, errorText);
    }
    return response;
  }).catch(err => {
    console.warn('Analytics request failed', err);
    return null;
  });
}

function parseStoredJson(key){
  try {
    const raw = localStorage.getItem(key);
    return raw ? JSON.parse(raw) : null;
  } catch (err) {
    console.warn(`Could not parse stored value ${key}`, err);
    return null;
  }
}

function isValidStoredPuzzleState(state){
  return Boolean(state?.puzzleData && isValidPuzzleFen(state.puzzleData.fen) && isValidPuzzleFen(state.boardFen));
}

function isPuzzleStateFreshForCurrentDay(state){
  if (!state || typeof state !== 'object') return false;
  const loadedAt = Number(state.puzzleLoadedAt) || 0;
  if (!loadedAt) return false;
  const windowStart = getCurrentWindowStartMs();
  return loadedAt >= windowStart;
}

function getStoredPuzzleState(){
  const scoped = parseStoredJson(getPuzzleStorageKey());
  if (isValidStoredPuzzleState(scoped)) return scoped;
  if (getTelegramInitData()) return null;
  const legacy = parseStoredJson(PUZZLE_STORAGE_KEY);
  return isValidStoredPuzzleState(legacy) ? legacy : null;
}

function getStoredHistoryState(){
  const scoped = parseStoredJson(getHistoryStorageKey());
  if (scoped) return scoped;
  if (getTelegramInitData()) return null;
  return parseStoredJson(HISTORY_STORAGE_KEY);
}

function migrateLegacyLocalState(){
  if (getTelegramInitData()) return;
  try {
    const scopedPuzzle = parseStoredJson(getPuzzleStorageKey());
    const legacyPuzzle = parseStoredJson(PUZZLE_STORAGE_KEY);
    if (!isValidStoredPuzzleState(scopedPuzzle) && isValidStoredPuzzleState(legacyPuzzle)){
      localStorage.setItem(getPuzzleStorageKey(), JSON.stringify(legacyPuzzle));
    }

    const scopedHistory = parseStoredJson(getHistoryStorageKey());
    const legacyHistory = parseStoredJson(HISTORY_STORAGE_KEY);
    if (!scopedHistory && legacyHistory){
      localStorage.setItem(getHistoryStorageKey(), JSON.stringify(legacyHistory));
    }
  } catch (err) {
    console.warn('Could not migrate legacy local state', err);
  }
}

function buildCurrentPuzzleState(){
  if (!puzzleData) return null;
  const payload = {
    puzzleData,
    puzzleMode,
    puzzleSolutionMoves,
    puzzleMoveIndex,
    puzzleSolved,
    puzzleStartFen,
    puzzlePlayerColor,
    puzzleSolutionTargetFen,
    puzzleLoadedAt,
    boardFen: boardToFen(boardState),
    castlingRights,
    activeColor,
    moveHistory,
    historyStartFen,
    puzzleLockedAfterError,
    puzzleErrorCount
  };
  const normalizedSet = normalizeWeeklyPuzzleSet(weeklyPuzzleSet);
  if (normalizedSet){
    payload.weeklyPuzzleSet = normalizedSet;
  }
  return payload;
}

function buildCurrentHistoryState(){
  if (!historyStartFen || (historyStartFen === START_FEN && !moveHistory.length)) return null;
  return { startFen: historyStartFen, moves: moveHistory };
}

function collectCloudState(){
  const settings = {
    soundEnabled: loadSoundPreference(),
    palette: loadPalettePreference(),
    pieceSet: activePieceSetName || loadPieceSetPreference()
  };
  const state = {
    version: 1,
    savedAt: Date.now(),
    quota: quotaStateCache || loadQuotaState(),
    adminAccess: loadAdminAccessState(),
    settings,
    soundEnabled: settings.soundEnabled,
    palette: settings.palette,
    pieceSet: settings.pieceSet
  };
  if (cloudQuotaResetAt) state.quotaResetAt = cloudQuotaResetAt;
  const puzzle = buildCurrentPuzzleState() || getStoredPuzzleState();
  const history = buildCurrentHistoryState() || getStoredHistoryState();
  if (puzzle?.puzzleData && puzzle?.boardFen) state.puzzle = puzzle;
  if (history) state.history = history;
  return state;
}

function getCloudStateSavedAt(appState){
  const state = appState?.state || appState;
  const savedAt = Number(state?.savedAt) || 0;
  return savedAt > 0 ? savedAt : 0;
}

function shouldAcceptCloudState(appState){
  if (puzzleLoading) return false;
  if (appBootstrapComplete && Date.now() < cloudStateIgnoreUntil) return false;
  const cloudSavedAt = getCloudStateSavedAt(appState);
  if (!cloudSavedAt) return true;
  const localBaseline = Math.max(latestLocalStateSavedAt, lastAppliedCloudStateSavedAt);
  if (!localBaseline) return true;
  if (cloudSavedAt < localBaseline) return false;

  const cloudPuzzle = getCloudPuzzleFromState(appState);
  const localPuzzle = buildCurrentPuzzleState() || getStoredPuzzleState();
  const cloudPuzzleKey = getPuzzleKey(cloudPuzzle?.puzzleData || null);
  const localPuzzleKey = getPuzzleKey(localPuzzle?.puzzleData || null);
  if (cloudPuzzleKey && localPuzzleKey && cloudPuzzleKey === localPuzzleKey){
    const cloudProgress = Math.max(
      Number(cloudPuzzle?.puzzleMoveIndex) || 0,
      Array.isArray(cloudPuzzle?.moveHistory) ? cloudPuzzle.moveHistory.length : 0
    );
    const localProgress = Math.max(
      Number(localPuzzle?.puzzleMoveIndex) || 0,
      Array.isArray(localPuzzle?.moveHistory) ? localPuzzle.moveHistory.length : 0
    );
    if (cloudProgress < localProgress) return false;
  }
  return true;
}

function applyCloudState(appState){
  const state = appState?.state || appState;
  if (!state || typeof state !== 'object') return false;

  isApplyingCloudState = true;
  try {
    if (Object.prototype.hasOwnProperty.call(state, 'quota')){
      if (state.quota){
        quotaStateCache = {
          windowStart: Number(state.quota.windowStart) || 0,
          started: Number(state.quota.started) || 0,
          solved: Number(state.quota.solved) || 0,
          bonusActivated: Boolean(state.quota.bonusActivated),
          dayDone: Boolean(state.quota.dayDone),
          bonusUnlocked: Boolean(state.quota.bonusUnlocked)
        };
        localStorage.setItem(getQuotaStorageKey(), JSON.stringify(quotaStateCache));
      }
    }
    if (Object.prototype.hasOwnProperty.call(state, 'quotaResetAt')){
      cloudQuotaResetAt = Number(state.quotaResetAt) || 0;
    }
    if (Object.prototype.hasOwnProperty.call(state, 'adminAccess') && state.adminAccess){
      const attempts = Number(state.adminAccess.attemptsLeft);
      saveAdminAccessState({
        unlimitedTasks: Boolean(state.adminAccess.unlimitedTasks),
        attemptsLeft: Number.isFinite(attempts) ? Math.max(0, Math.min(3, attempts)) : 3,
        updatedAt: Number(state.adminAccess.updatedAt) || 0
      });
    }
    if (Object.prototype.hasOwnProperty.call(state, 'puzzle')){
      if (isValidStoredPuzzleState(state.puzzle)){
        localStorage.setItem(getPuzzleStorageKey(), JSON.stringify(state.puzzle));
      }
    }
    if (Object.prototype.hasOwnProperty.call(state, 'history')){
      if (state.history){
        localStorage.setItem(getHistoryStorageKey(), JSON.stringify(state.history));
      }
    }
    const settings = state.settings && typeof state.settings === 'object' ? state.settings : {};
    if (Object.prototype.hasOwnProperty.call(settings, 'palette') && boardPalettes[settings.palette]){
      localStorage.setItem(PALETTE_STORAGE_KEY, settings.palette);
      applyBoardPalette(settings.palette);
    }
    if (Object.prototype.hasOwnProperty.call(settings, 'soundEnabled')){
      saveSoundPreference(Boolean(settings.soundEnabled));
    }
    if (Object.prototype.hasOwnProperty.call(settings, 'pieceSet') && PIECE_SETS[settings.pieceSet]){
      localStorage.setItem(PIECE_SET_STORAGE_KEY, settings.pieceSet);
      applyPieceSet(settings.pieceSet);
    }
    if (Object.prototype.hasOwnProperty.call(state, 'palette') && boardPalettes[state.palette]){
      localStorage.setItem(PALETTE_STORAGE_KEY, state.palette);
      applyBoardPalette(state.palette);
    }
    if (Object.prototype.hasOwnProperty.call(state, 'soundEnabled')){
      saveSoundPreference(Boolean(state.soundEnabled));
    }
    if (Object.prototype.hasOwnProperty.call(state, 'pieceSet') && PIECE_SETS[state.pieceSet]){
      localStorage.setItem(PIECE_SET_STORAGE_KEY, state.pieceSet);
      applyPieceSet(state.pieceSet);
    }
  } catch (err) {
    console.warn('Could not apply cloud state', err);
    return false;
  } finally {
    isApplyingCloudState = false;
  }
  const cloudSavedAt = getCloudStateSavedAt(appState);
  if (cloudSavedAt){
    lastAppliedCloudStateSavedAt = Math.max(lastAppliedCloudStateSavedAt, cloudSavedAt);
  }
  return true;
}

function scheduleCloudStateSave(){
  if (isApplyingCloudState || !getTelegramInitData()) return;
  const now = Date.now();
  latestLocalStateSavedAt = Math.max(latestLocalStateSavedAt, now);
  cloudStateIgnoreUntil = Math.max(cloudStateIgnoreUntil, now + 2500);
  if (cloudStateSaveTimerId) clearTimeout(cloudStateSaveTimerId);
  cloudStateSaveTimerId = setTimeout(() => {
    cloudStateSaveTimerId = null;
    saveCloudStateNow();
  }, 500);
}

function saveCloudStateNow(options = {}){
  if (isApplyingCloudState || !getTelegramInitData()) return Promise.resolve(null);
  if (cloudStateSaveTimerId){
    clearTimeout(cloudStateSaveTimerId);
    cloudStateSaveTimerId = null;
  }
  const state = collectCloudState();
  latestLocalStateSavedAt = Math.max(latestLocalStateSavedAt, Number(state.savedAt) || 0);
  cloudStateIgnoreUntil = Math.max(cloudStateIgnoreUntil, Date.now() + 1000);
  return sendAnalytics('/api/state/save', { state }, options);
}

function waitForPromise(promise, timeoutMs){
  return Promise.race([
    promise,
    new Promise(resolve => setTimeout(() => resolve(null), timeoutMs))
  ]);
}

function getCloudPuzzleFromState(appState){
  return appState?.state?.puzzle || appState?.puzzle || null;
}

function shouldHydratePuzzleFromCloud(cloudPuzzle){
  if (!isValidStoredPuzzleState(cloudPuzzle)) return false;
  const localPuzzleState = buildCurrentPuzzleState() || getStoredPuzzleState();
  const cloudPuzzleKey = getPuzzleKey(cloudPuzzle?.puzzleData || null) || '';
  const currentPuzzleKey = getPuzzleKey(puzzleData || null) || '';
  const localPuzzleKey = getPuzzleKey(localPuzzleState?.puzzleData || null) || currentPuzzleKey;
  const localBoardFen = String(localPuzzleState?.boardFen || '');
  const cloudBoardFen = String(cloudPuzzle?.boardFen || '');
  const localMoveIndex = Number(localPuzzleState?.puzzleMoveIndex) || 0;
  const cloudMoveIndex = Number(cloudPuzzle?.puzzleMoveIndex) || 0;
  const localSolved = Boolean(localPuzzleState?.puzzleSolved);
  const cloudSolved = Boolean(cloudPuzzle?.puzzleSolved);
  return Boolean(
    !appBootstrapComplete ||
    !puzzleData ||
    !currentPuzzleKey ||
    !cloudPuzzleKey ||
    localPuzzleKey !== cloudPuzzleKey ||
    localBoardFen !== cloudBoardFen ||
    localMoveIndex !== cloudMoveIndex ||
    localSolved !== cloudSolved
  );
}

async function refreshCloudStateFromServer(){
  if (!getTelegramInitData() || cloudSyncInFlight) return null;
  cloudSyncInFlight = true;
  try {
    const response = await sendAnalytics('/api/state/load');
    const data = response?.ok ? await response.json() : null;
    if (!data?.app_state) return data;
    if (!shouldAcceptCloudState(data.app_state)) return data;
    const cloudPuzzle = getCloudPuzzleFromState(data.app_state);
    const shouldHydrateCloudPuzzle = shouldHydratePuzzleFromCloud(cloudPuzzle);
    applyCloudState(data.app_state);
    if (shouldHydrateCloudPuzzle){
      hydratePuzzleState({ suppressRender: false });
    } else {
      updatePuzzleStatus();
    }
    return data;
  } catch (err){
    console.warn('Cloud state refresh failed', err);
    return null;
  } finally {
    cloudSyncInFlight = false;
  }
}

function startCloudSyncPolling(){
  if (!getTelegramInitData() || cloudSyncTimerId) return;
  cloudSyncTimerId = setInterval(() => {
    if (document.hidden) return;
    refreshCloudStateFromServer();
  }, 15000);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden){
      refreshCloudStateFromServer();
    }
  });
}

function recordMiniAppOpen(){
  if (analyticsOpenSent) return;
  analyticsOpenSent = true;
  analyticsOpenPromise = sendAnalytics('/api/app/open')
    .then(response => response?.ok ? response.json() : null)
    .then(data => {
      analyticsSessionId = data?.session_id || null;
      if (data?.app_state){
        if (!shouldAcceptCloudState(data.app_state)){
          return data;
        }
        const cloudPuzzle = getCloudPuzzleFromState(data.app_state);
        const shouldHydrateCloudPuzzle = shouldHydratePuzzleFromCloud(cloudPuzzle);
        applyCloudState(data.app_state);
        if (shouldHydrateCloudPuzzle){
          hydratePuzzleState({ suppressRender: false });
        }
      }
      return data;
    })
    .catch(err => {
      console.warn('Mini App open analytics failed', err);
      return null;
    });
}

function endMiniAppSession(){
  saveCloudStateNow({ beacon: true });
  if (!analyticsSessionId) return;
  sendAnalytics('/api/session/end', { sessionId: analyticsSessionId }, { beacon: true });
  analyticsSessionId = null;
}

function trackMiniAppEvent(eventName, eventData = {}, options = {}){
  if (!eventName) return;
  sendAnalytics('/api/events', { eventName, eventData }, options);
}

function initTelegram(){
  if (!tg) return;
  updateAppSafeArea();
  tg.ready();
  tg.expand();
  tg.disableVerticalSwipes?.();
  applyTelegramTheme();
  bindTelegramEvent('themeChanged', applyTelegramTheme);
  bindTelegramEvent('viewportChanged', updateAppSafeArea);
  bindTelegramEvent('safeAreaChanged', updateAppSafeArea);
  bindTelegramEvent('contentSafeAreaChanged', updateAppSafeArea);
  recordMiniAppOpen();
  startCloudSyncPolling();
}

function setPromotionIcons(color){
  const iconMap = color === 'w' ? WHITE_SVG : BLACK_SVG;
  promotionButtons.forEach(btn => {
    const pieceCode = btn.dataset.piece;
    const key = color === 'w' ? pieceCode.toUpperCase() : pieceCode;
    const img = btn.querySelector('img');
    if (img) img.src = iconMap[key] || '';
  });
}

function openPromotionDialog(color){
  if (!promotionOverlay) return;
  setPromotionIcons(color);
  promotionOverlay.classList.add('active');
}

function closePromotionDialog(){
  if (!promotionOverlay) return;
  promotionOverlay.classList.remove('active');
}

function openPuzzleOverlay({ title = '', subtitle = '', actions = [], variant = '', rating = 0 } = {}){
  if (!puzzleOverlayEl || !puzzleOverlayTitleEl || !puzzleOverlayActionsEl) return;
  puzzleOverlayTitleEl.textContent = title;
  if (puzzleOverlaySubtitleEl){
    puzzleOverlaySubtitleEl.textContent = subtitle;
  }
  puzzleOverlayActionsEl.innerHTML = '';
  actions.forEach(action => puzzleOverlayActionsEl.appendChild(action));
  puzzleOverlayEl.classList.toggle('solved', variant === 'solved');
  renderPuzzleOverlayStars(variant === 'solved' ? rating : 0);
  puzzleOverlayEl.classList.add('active');
}

function closePuzzleOverlay(){
  if (!puzzleOverlayEl || !puzzleOverlayTitleEl || !puzzleOverlayActionsEl) return;
  puzzleOverlayEl.classList.remove('active');
  puzzleOverlayEl.classList.remove('solved');
  puzzleOverlayTitleEl.textContent = '';
  if (puzzleOverlaySubtitleEl){
    puzzleOverlaySubtitleEl.textContent = '';
  }
  puzzleOverlayActionsEl.innerHTML = '';
  renderPuzzleOverlayStars(0);
}

function renderPuzzleOverlayStars(rating){
  if (!puzzleOverlayRatingEl) return;
  puzzleOverlayRatingEl.innerHTML = '';
  const normalized = Math.max(0, Math.min(3, Number(rating) || 0));
  if (!normalized){
    puzzleOverlayRatingEl.classList.remove('visible');
    puzzleOverlayRatingEl.removeAttribute('aria-label');
    return;
  }

  for (let i=1; i<=3; i++){
    const star = document.createElement('img');
    star.src = 'assets/stars/gold-star.svg';
    star.alt = '';
    star.decoding = 'async';
    star.loading = 'eager';
    star.setAttribute('aria-hidden', 'true');
    star.className = 'puzzle-star' + (i <= normalized ? '' : ' inactive');
    star.style.animationDelay = `${(i - 1) * 110}ms`;
    puzzleOverlayRatingEl.appendChild(star);
  }
  puzzleOverlayRatingEl.classList.add('visible');
  puzzleOverlayRatingEl.setAttribute('aria-label', `Оценка решения: ${normalized} из 3`);
}

function calculatePuzzleStarRating(){
  if (puzzleErrorCount <= 0) return 3;
  if (puzzleErrorCount === 1) return 2;
  return 1;
}

function fenToBoard(fen){
  // returns 8x8 array; each cell is piece char or ''
  const placement = fen.split(' ')[0];
  const rows = placement.split('/');
  if (rows.length !== 8) throw new Error('Bad FEN');
  const b = [];
  for (const r of rows){
    const row = [];
    for (const ch of r){
      if (/[1-8]/.test(ch)){
        for (let i=0;i<Number(ch);i++) row.push('');
      } else {
        row.push(ch);
      }
    }
    if (row.length !== 8) throw new Error('Bad FEN row');
    b.push(row);
  }
  return b;
}

function parseFenState(fen){
  const parts = fen.split(' ');
  const board = fenToBoard(fen);
  const active = parts[1] === 'b' ? 'b' : 'w';
  const castlingPart = parts[2] || '-';
  const epPart = parts[3] || '-';
  const castling = { w: { K: false, Q: false }, b: { K: false, Q: false } };
  if (castlingPart && castlingPart !== '-'){
    for (const ch of castlingPart){
      if (ch === 'K') castling.w.K = true;
      if (ch === 'Q') castling.w.Q = true;
      if (ch === 'k') castling.b.K = true;
      if (ch === 'q') castling.b.Q = true;
    }
  }
  const enPassant = /^[a-h][1-8]$/.test(epPart) ? epPart : '-';
  return { board, active, castling, enPassant };
}

function isValidPuzzleFen(fen){
  if (typeof fen !== 'string') return false;
  const [placement, turn] = fen.trim().split(/\s+/);
  if (!/^[prnbqkPRNBQK1-8/]+$/.test(placement || '') || !['w','b'].includes(turn)) return false;
  try {
    const board = fenToBoard(fen.trim());
    const pieces = board.flat();
    return pieces.filter(piece => piece === 'K').length === 1 && pieces.filter(piece => piece === 'k').length === 1;
  } catch (_) {
    return false;
  }
}

function loadPositionFromFen(fen, options = {}){
  const { preservePuzzleProgress = false, persist = true } = options;
  cancelPendingAutoOpponentMove();
  const parsed = parseFenState(fen);
  boardState = parsed.board;
  activeColor = parsed.active;
  castlingRights = parsed.castling;
  enPassantTarget = parsed.enPassant || '-';
  historyStartFen = fen;
  moveHistory = [];
  if (persist) persistMoveHistory();
  const hasSolution = puzzleSolutionMoves.length > 0;
  if (!preservePuzzleProgress){
    puzzlePlayerColor = parsed.active;
    puzzleMode = hasSolution;
    puzzleSolved = false;
    puzzleMoveIndex = 0;
    puzzleLockedAfterError = false;
  } else {
    puzzleMode = puzzleMode && hasSolution;
    puzzlePlayerColor = puzzlePlayerColor || parsed.active;
  }
  updateBoardOrientationForPlayer();
  promotionState = null;
  resetSelection();
  closePromotionDialog();
  closePuzzleOverlay();
  const rendered = render();
  updatePuzzleStatus();
  if (persist && rendered) persistPuzzleState();
  return rendered;
}

function boardToFen(b){
  // only placement part (enough for visual)
  const rows = b.map(row => {
    let out = '';
    let empties = 0;
    for (const cell of row){
      if (!cell){
        empties++;
      } else {
        if (empties){ out += String(empties); empties = 0; }
        out += cell;
      }
    }
    if (empties) out += String(empties);
    return out;
  });
  const castle = getCastlingFen();
  const ep = enPassantTarget || '-';
  return rows.join('/') + ` ${activeColor} ${castle} ${ep} 0 1`;
}

function getCastlingFen(){
  let out = '';
  if (castlingRights.w.K) out += 'K';
  if (castlingRights.w.Q) out += 'Q';
  if (castlingRights.b.K) out += 'k';
  if (castlingRights.b.Q) out += 'q';
  return out || '-';
}

function persistPuzzleState(){
  try{
    const payload = buildCurrentPuzzleState();
    if (!payload) return;
    localStorage.setItem(getPuzzleStorageKey(), JSON.stringify(payload));
    scheduleCloudStateSave();
  } catch (err){
    console.warn('Не удалось сохранить состояние задачи', err);
  }
}

function persistMoveHistory(){
  try{
    const payload = buildCurrentHistoryState();
    if (!payload) return;
    localStorage.setItem(getHistoryStorageKey(), JSON.stringify(payload));
    scheduleCloudStateSave();
  } catch (err){
    console.warn('Не удалось сохранить историю ходов', err);
  }
}

function resetMoveHistory(startFen){
  historyStartFen = startFen || boardToFen(boardState);
  moveHistory = [];
  persistMoveHistory();
}

function recordMoveToHistory({ fromR, fromC, toR, toC, promotionPiece = null, fenBefore, fenAfter }){
  if (!fenAfter) return;
  const fromSq = coordToNotation(fromR, fromC);
  const toSq = coordToNotation(toR, toC);
  const promo = promotionPiece ? promotionPiece.toLowerCase() : '';
  const uci = `${fromSq}${toSq}${promo}`;
  let san = null;
  if (typeof Chess === 'function'){
    try{
      const chess = new Chess(fenBefore || historyStartFen);
      const move = chess.move({ from: fromSq, to: toSq, promotion: promo || undefined });
      san = move?.san || null;
    } catch (err){
      console.warn('Не удалось сконвертировать ход в SAN', err);
    }
  }
  moveHistory.push({
    san: san || uci,
    uci,
    fen: fenAfter,
    active: fenAfter.split(' ')[1] === 'b' ? 'b' : 'w'
  });
  persistMoveHistory();
}

function coordToDisplay(r,c){
  // apply flip mapping
  if (!flipped) return { r, c };
  return { r: 7 - r, c: 7 - c };
}

function displayToCoord(dr,dc){
  // reverse mapping
  if (!flipped) return { r: dr, c: dc };
  return { r: 7 - dr, c: 7 - dc };
}

function getDisplayFiles(){
  const files = ['a','b','c','d','e','f','g','h'];
  return flipped ? [...files].reverse() : files;
}

function getDisplayRanks(){
  const ranks = ['8','7','6','5','4','3','2','1'];
  return flipped ? [...ranks].reverse() : ranks;
}

function isWhite(piece){ return piece === piece.toUpperCase(); }
function isBlack(piece){ return piece === piece.toLowerCase(); }

function isPathClear(fromR, fromC, toR, toC, board = boardState){
  const stepR = Math.sign(toR - fromR);
  const stepC = Math.sign(toC - fromC);
  let r = fromR + stepR;
  let c = fromC + stepC;
  while (r !== toR || c !== toC){
    if (board[r][c]) return false;
    r += stepR;
    c += stepC;
  }
  return true;
}

function isLegalPawnMove(piece, fromR, fromC, toR, toC, board = boardState, enPassant = enPassantTarget){
  const dir = piece === 'P' ? -1 : 1;
  const startRow = piece === 'P' ? 6 : 1;
  const target = board[toR][toC];
  const forward = fromC === toC && target === '';
  const doubleForward = fromC === toC && target === '' && fromR === startRow && toR === fromR + 2*dir && board[fromR + dir][fromC] === '';
  const capture = Math.abs(toC - fromC) === 1 && toR === fromR + dir && target && ((isWhite(piece) && isBlack(target)) || (isBlack(piece) && isWhite(target)));
  const enPassantCapture =
    Math.abs(toC - fromC) === 1 &&
    toR === fromR + dir &&
    target === '' &&
    typeof enPassant === 'string' &&
    enPassant !== '-' &&
    files.indexOf(enPassant[0]) === toC &&
    ranks.indexOf(enPassant[1]) === toR;
  return (forward && toR === fromR + dir) || doubleForward || capture || enPassantCapture;
}

function isLegalKnightMove(fromR, fromC, toR, toC){
  const dr = Math.abs(toR - fromR);
  const dc = Math.abs(toC - fromC);
  return dr * dc === 2;
}

function isLegalBishopMove(fromR, fromC, toR, toC, board = boardState){
  if (Math.abs(toR - fromR) !== Math.abs(toC - fromC)) return false;
  return isPathClear(fromR, fromC, toR, toC, board);
}

function isLegalRookMove(fromR, fromC, toR, toC, board = boardState){
  if (fromR !== toR && fromC !== toC) return false;
  return isPathClear(fromR, fromC, toR, toC, board);
}

function isLegalQueenMove(fromR, fromC, toR, toC, board = boardState){
  return isLegalRookMove(fromR, fromC, toR, toC, board) || isLegalBishopMove(fromR, fromC, toR, toC, board);
}

function isLegalKingMove(fromR, fromC, toR, toC, board = boardState, rights = castlingRights, { allowCastling = true } = {}){
  const dr = Math.abs(toR - fromR);
  const dc = Math.abs(toC - fromC);
  if (dr <= 1 && dc <= 1) return true;
  if (!allowCastling) return false;
  const piece = board[fromR][fromC];
  const color = isWhite(piece) ? 'w' : 'b';
  if (dr === 0 && dc === 2){
    const side = toC > fromC ? 'K' : 'Q';
    return canCastle(color, side, board, rights);
  }
  return false;
}

function isLegalMove(fromR, fromC, toR, toC, board = boardState, rights = castlingRights, enPassant = enPassantTarget, opts = {}){
  const { allowCastling = true } = opts;
  if (fromR === toR && fromC === toC) return false;
  if (toR < 0 || toR > 7 || toC < 0 || toC > 7) return false;

  const piece = board[fromR][fromC];
  if (!piece) return false;

  const target = board[toR][toC];
  if (target){
    if (isWhite(piece) === isWhite(target)) return false;
  }

  switch (piece.toLowerCase()){
    case 'p':
      return isLegalPawnMove(piece, fromR, fromC, toR, toC, board, enPassant);
    case 'n':
      return isLegalKnightMove(fromR, fromC, toR, toC);
    case 'b':
      return isLegalBishopMove(fromR, fromC, toR, toC, board);
    case 'r':
      return isLegalRookMove(fromR, fromC, toR, toC, board);
    case 'q':
      return isLegalQueenMove(fromR, fromC, toR, toC, board);
    case 'k':
      return isLegalKingMove(fromR, fromC, toR, toC, board, rights, { allowCastling });
    default:
      return false;
  }
}

function cloneBoard(board){
  return board.map(row => [...row]);
}

function isSquareAttacked(board, targetR, targetC, attackerColor, rights = castlingRights){
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      const piece = board[r][c];
      if (!piece) continue;
      if (attackerColor === 'w' && !isWhite(piece)) continue;
      if (attackerColor === 'b' && !isBlack(piece)) continue;
      if (isLegalMove(r, c, targetR, targetC, board, rights, { allowCastling: false })) return true;
    }
  }
  return false;
}

function getKingPosition(board, color){
  const kingChar = color === 'w' ? 'K' : 'k';
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      if (board[r][c] === kingChar){
        return { r, c };
      }
    }
  }
  return null;
}

function isKingInCheck(board, color, rights = castlingRights){
  const kingPos = getKingPosition(board, color);
  if (!kingPos) return false;
  const attacker = color === 'w' ? 'b' : 'w';
  return isSquareAttacked(board, kingPos.r, kingPos.c, attacker, rights);
}

function canCastle(color, side, board = boardState, rights = castlingRights){
  const rightsForColor = rights[color];
  if (!rightsForColor) return false;
  if (side === 'K' && !rightsForColor.K) return false;
  if (side === 'Q' && !rightsForColor.Q) return false;

  const row = color === 'w' ? 7 : 0;
  const kingCol = 4;
  const rookCol = side === 'K' ? 7 : 0;
  const king = color === 'w' ? 'K' : 'k';
  const rook = color === 'w' ? 'R' : 'r';
  if (board[row][kingCol] !== king || board[row][rookCol] !== rook) return false;

  const throughCols = side === 'K' ? [5,6] : [3,2];
  if (!isPathClear(row, kingCol, row, rookCol, board)) return false;
  if (isKingInCheck(board, color, rights)) return false;
  const opponent = color === 'w' ? 'b' : 'w';
  for (const col of throughCols){
    if (isSquareAttacked(board, row, col, opponent, rights)) return false;
  }
  return true;
}

function isCastlingMove(piece, fromR, fromC, toR, toC){
  if (piece.toLowerCase() !== 'k') return false;
  if (fromR !== toR) return false;
  return Math.abs(toC - fromC) === 2;
}

function moveLeavesKingInCheck(fromR, fromC, toR, toC, board = boardState, rights = castlingRights, enPassant = enPassantTarget){
  const piece = board[fromR][fromC];
  const movingColor = isWhite(piece) ? 'w' : 'b';
  const next = cloneBoard(board);
  const nextRights = JSON.parse(JSON.stringify(rights));
  if (isCastlingMove(piece, fromR, fromC, toR, toC)){
    const isKingSide = toC > fromC;
    const rookFromC = isKingSide ? 7 : 0;
    const rookToC = isKingSide ? 5 : 3;
    next[toR][toC] = piece;
    next[fromR][fromC] = '';
    next[fromR][rookFromC] = '';
    next[fromR][rookToC] = isWhite(piece) ? 'R' : 'r';
  } else {
    const isEnPassantCapture =
      piece &&
      piece.toLowerCase() === 'p' &&
      fromC !== toC &&
      !next[toR][toC] &&
      typeof enPassant === 'string' &&
      enPassant !== '-' &&
      files.indexOf(enPassant[0]) === toC &&
      ranks.indexOf(enPassant[1]) === toR;
    if (isEnPassantCapture){
      next[fromR][toC] = '';
    }
    next[toR][toC] = piece;
    next[fromR][fromC] = '';
  }
  return isKingInCheck(next, movingColor, nextRights);
}

function isMoveAllowed(fromR, fromC, toR, toC){
  if (!isLegalMove(fromR, fromC, toR, toC, boardState, castlingRights, enPassantTarget)) return false;
  return !moveLeavesKingInCheck(fromR, fromC, toR, toC, boardState, castlingRights, enPassantTarget);
}

function getLegalMovesForPiece(fromR, fromC, color = activeColor){
  const piece = boardState[fromR][fromC];
  if (!piece) return [];
  if (color === 'w' && isBlack(piece)) return [];
  if (color === 'b' && isWhite(piece)) return [];

  const moves = [];
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      if (isMoveAllowed(fromR, fromC, r, c)){
        moves.push({ r, c });
      }
    }
  }
  return moves;
}

function playerHasLegalMoves(color){
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      const piece = boardState[r][c];
      if (!piece) continue;
      if (color === 'w' && !isWhite(piece)) continue;
      if (color === 'b' && !isBlack(piece)) continue;
      if (getLegalMovesForPiece(r, c, color).length) return true;
    }
  }
  return false;
}

function playSound(url){
  if (!soundEnabled || !url) return;
  const ctx = createAudioContext();
  if (!ctx) return;
  if (ctx.state === 'suspended'){
    unlockAudioContext();
    return;
  }
  const buffer = audioBuffers.get(url);
  if (!buffer){
    preloadAudioBuffers();
    return;
  }
  const source = ctx.createBufferSource();
  source.buffer = buffer;
  source.connect(ctx.destination);
  const startAt = ctx.currentTime + 0.005;
  source.start(startAt);
}

function playMoveAudio(){
  const inCheck = isKingInCheck(boardState, activeColor);
  const hasMoves = playerHasLegalMoves(activeColor);
  const isMate = inCheck && !hasMoves;
  if (isMate || inCheck){
    playSound(AUDIO_FILES.check);
  } else {
    playSound(AUDIO_FILES.move);
  }
}

function resetSelection(){
  selectedSquare = null;
  highlightedMoves = [];
}

function selectSquare(r, c){
  selectedSquare = { r, c };
  const fromPiece = boardState[r][c];
  highlightedMoves = getLegalMovesForPiece(r, c).map(move => {
    const targetPiece = boardState[move.r][move.c];
    const isCapture = Boolean(targetPiece) && ((isWhite(fromPiece) && isBlack(targetPiece)) || (isBlack(fromPiece) && isWhite(targetPiece)));
    return { ...move, capture: isCapture };
  });
}

function handleSquareTap(r, c){
  if (puzzleLoading) return;
  if (puzzleMode && puzzleLockedAfterError){
    updatePuzzleFeedback('wrong', 'Возьмите новую задачу, чтобы продолжить.');
    return;
  }
  if (puzzleMode && !puzzleSolved && activeColor !== puzzlePlayerColor){
    return;
  }

  if (selectedSquare && highlightedMoves.some(m => m.r === r && m.c === c)){
    performMove(selectedSquare.r, selectedSquare.c, r, c);
    return;
  }

  const piece = boardState[r][c];
  if (piece && ((activeColor === 'w' && isWhite(piece)) || (activeColor === 'b' && isBlack(piece)))){
    selectSquare(r, c);
  } else {
    resetSelection();
  }
  if (!refreshBoardSelectionHighlights()) render();
}

function updateStatus(){
  if (!statusEl) return;
  const hasPieces = boardState.some(row => row.some(Boolean));
  if (!hasPieces){
    statusEl.textContent = 'Загружаем задачу...';
    statusEl.classList.remove('mate');
    return;
  }
  const inCheck = isKingInCheck(boardState, activeColor);
  const hasMoves = playerHasLegalMoves(activeColor);
  if (inCheck && !hasMoves){
    const loser = activeColor === 'w' ? 'белым' : 'черным';
    const winner = activeColor === 'w' ? 'Черные' : 'Белые';
    statusEl.textContent = `Мат ${loser}. ${winner} победили.`;
    statusEl.classList.add('mate');
    return;
  }
  statusEl.classList.remove('mate');
  if (!inCheck && !hasMoves){
    statusEl.textContent = 'Пат. Ничья.';
    return;
  }
  if (inCheck){
    statusEl.textContent = `Шах ${activeColor === 'w' ? 'белым' : 'черным'}.`;
    return;
  }
  statusEl.textContent = `Ход ${activeColor === 'w' ? 'белых' : 'черных'}.`;
}

function updatePuzzleStatus(){
  if (!puzzleStatusEl) return;
  if (puzzleLoading){
    setPuzzleButtonDisabled(true);
    puzzleStatusEl.textContent = 'Загрузка задачи...';
    return;
  }
  const quota = getQuotaInfo();
  if (!puzzleData && !quota.state.dayDone && quota.state.started > quota.state.solved){
    setPuzzleButtonDisabled(false);
    puzzleStatusEl.textContent = 'Не удалось восстановить задачу. Загрузите её снова.';
    return;
  }
  toggleBonusPanel(quota.bonusAvailable);
  if (quota.unlimited){
    setPuzzleButtonDisabled(false);
    stopQuotaTimer();
    if (puzzleMode && puzzleData && !puzzleSolved){
      puzzleStatusEl.textContent = `Ход ${activeColor === 'w' ? 'белых' : 'черных'}\nНайди выигрышное продолжение`;
      return;
    }
    puzzleStatusEl.textContent = puzzleSolved ? 'Задача решена. Безлимит задач включен.' : 'Безлимит задач включен.';
    return;
  }

  if (puzzleMode && puzzleData && !puzzleSolved){
    setPuzzleButtonDisabled(quota.blocked);
    puzzleStatusEl.textContent = `Ход ${activeColor === 'w' ? 'белых' : 'черных'}\nНайди выигрышное продолжение`;
    return;
  }

  if (quota.blocked && !quota.bonusAvailable){
    const remaining = formatDuration(quota.remainingMs);
    const prefix = quota.state.dayDone ? 'На сегодня всё.' : 'Дневной лимит выполнен.';
    puzzleStatusEl.textContent = `${prefix} Новые задачи через ${remaining}.`;
    setPuzzleButtonDisabled(true);
    ensureQuotaTimer();
    return;
  }
  setPuzzleButtonDisabled(quota.bonusAvailable);

  if (quota.blocked){
    ensureQuotaTimer();
  } else {
    stopQuotaTimer();
  }

  if (quota.bonusAvailable){
    puzzleStatusEl.textContent = 'Первая задача решена. Хотите бонусные задачи?';
    return;
  }
  if (quota.remaining > 0 && quota.state.started > 0){
    const label = quota.limit > DAILY_BASE_PUZZLE_LIMIT ? 'бонусных задач' : 'задач';
    puzzleStatusEl.textContent = `Доступно еще ${quota.remaining} ${label} сегодня.`;
    return;
  }
  if (puzzleSolved){
    puzzleStatusEl.textContent = 'Задача решена.';
    return;
  }
  if (puzzleMode && puzzleData){
    puzzleStatusEl.textContent = `Режим задачи: ход ${activeColor === 'w' ? 'белых' : 'черных'}.`;
    return;
  }
  if (puzzleData){
    puzzleStatusEl.textContent = 'Задача загружена.';
    return;
  }
  puzzleStatusEl.textContent = '';
}

function toggleBonusPanel(shouldShow){
  if (!bonusPanelEl) return;
  bonusPanelEl.hidden = !shouldShow;
}

function formatPublishTime(ts){
  if (!ts) return '';
  const date = new Date(Number(ts) * 1000);
  if (Number.isNaN(date.getTime())) return String(ts);
  return date.toLocaleString('ru-RU');
}

function updatePuzzleInfoDisplay(data, preparedSolution = null){
  puzzleData = data;
  puzzleStartFen = data?.fen || null;
  puzzleErrorCount = 0;
  if (puzzleTitleEl) puzzleTitleEl.textContent = data?.title || '';
  if (puzzleUrlEl){
    puzzleUrlEl.textContent = data?.url || '';
    puzzleUrlEl.href = data?.url || '#';
  }
  if (puzzlePublishEl) puzzlePublishEl.textContent = data?.publish_time ? formatPublishTime(data.publish_time) : '';
  if (puzzleFenEl) puzzleFenEl.textContent = data?.fen || '';
  if (puzzlePgnEl) puzzlePgnEl.textContent = data?.pgn || '';
  if (puzzleImageEl){
    puzzleImageEl.textContent = data?.image || '';
    puzzleImageEl.href = data?.image || '#';
  }
  const solution = preparedSolution || (data ? parseSolutionMovesFromPgn(data.pgn || '', puzzleStartFen) : {moves:[],finalFen:null,error:null});
  puzzleSolutionMoves = solution.moves;
  puzzleSolutionTargetFen = solution.finalFen;
  puzzleMoveIndex = 0;
  puzzleSolved = false;
  if (solution.error){
    updatePuzzleFeedback('error', solution.error);
  } else if (puzzleSolutionMoves.length){
    const startColor = (puzzleStartFen?.split(' ')[1] === 'b') ? 'b' : 'w';
    const playerColorLabel = startColor === 'b' ? 'черными' : 'белыми';
    updatePuzzleFeedback('idle');
  } else {
    updatePuzzleFeedback('idle');
  }
  updatePuzzleStatus();
}

function stateFromFen(fen){
  const parsed = parseFenState(fen || START_FEN);
  return {
    board: parsed.board,
    active: parsed.active,
    castling: parsed.castling,
    enPassant: parsed.enPassant || '-'
  };
}

function cloneState(state){
  return {
    board: cloneBoard(state.board),
    active: state.active,
    castling: JSON.parse(JSON.stringify(state.castling || {})),
    enPassant: state.enPassant || '-'
  };
}

function castlingToFen(rights){
  let out = '';
  if (rights?.w?.K) out += 'K';
  if (rights?.w?.Q) out += 'Q';
  if (rights?.b?.K) out += 'k';
  if (rights?.b?.Q) out += 'q';
  return out || '-';
}

function stateToFen(state){
  const rows = state.board.map(row => {
    let out = '';
    let empties = 0;
    for (const cell of row){
      if (!cell){
        empties++;
      } else {
        if (empties){ out += String(empties); empties = 0; }
        out += cell;
      }
    }
    if (empties) out += String(empties);
    return out;
  });
  const ep = state.enPassant || '-';
  return `${rows.join('/')}` + ` ${state.active} ${castlingToFen(state.castling)} ${ep} 0 1`;
}

function isMoveAllowedInState(state, fromR, fromC, toR, toC){
  if (!isLegalMove(fromR, fromC, toR, toC, state.board, state.castling, state.enPassant || '-')) return false;
  return !moveLeavesKingInCheck(fromR, fromC, toR, toC, state.board, state.castling, state.enPassant || '-');
}

function getLegalMovesForPieceInState(state, fromR, fromC){
  const piece = state.board[fromR][fromC];
  if (!piece) return [];
  if (state.active === 'w' && isBlack(piece)) return [];
  if (state.active === 'b' && isWhite(piece)) return [];

  const moves = [];
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      if (isMoveAllowedInState(state, fromR, fromC, r, c)){
        moves.push({ r, c });
      }
    }
  }
  return moves;
}

function applyMoveToState(state, { fromR, fromC, toR, toC, promotionPiece = null }){
  const piece = state.board[fromR][fromC];
  updateCastlingRightsForState(state, fromR, fromC, toR, toC, piece);

  const isPawn = piece && piece.toLowerCase() === 'p';
  const isEnPassantCapture =
    isPawn &&
    fromC !== toC &&
    !state.board[toR][toC] &&
    typeof state.enPassant === 'string' &&
    state.enPassant !== '-' &&
    files.indexOf(state.enPassant[0]) === toC &&
    ranks.indexOf(state.enPassant[1]) === toR;

  const normalizedPromotion = promotionPiece
    ? (isWhite(piece) ? promotionPiece.toUpperCase() : promotionPiece.toLowerCase())
    : null;
  const pieceToPlace = normalizedPromotion || piece;
  if (isCastlingMove(piece, fromR, fromC, toR, toC)){
    const isKingSide = toC > fromC;
    const rookFromC = isKingSide ? 7 : 0;
    const rookToC = isKingSide ? 5 : 3;
    state.board[fromR][fromC] = '';
    state.board[toR][toC] = piece;
    state.board[fromR][rookFromC] = '';
    state.board[fromR][rookToC] = isWhite(piece) ? 'R' : 'r';
  } else {
    if (isEnPassantCapture){
      state.board[fromR][toC] = '';
    }
    state.board[fromR][fromC] = '';
    state.board[toR][toC] = pieceToPlace;
  }

  state.enPassant = '-';
  if (isPawn && Math.abs(toR - fromR) === 2){
    const epR = (fromR + toR) / 2;
    state.enPassant = coordToNotation(epR, fromC);
  }
  state.active = state.active === 'w' ? 'b' : 'w';
}

function updateCastlingRightsForState(state, fromR, fromC, toR, toC, piece){
  const rights = state.castling;
  const pieceColor = isWhite(piece) ? 'w' : 'b';
  if (piece.toLowerCase() === 'k'){
    rights[pieceColor].K = false;
    rights[pieceColor].Q = false;
  }
  if (piece.toLowerCase() === 'r'){
    if (pieceColor === 'w'){
      if (fromR === 7 && fromC === 0) rights.w.Q = false;
      if (fromR === 7 && fromC === 7) rights.w.K = false;
    } else {
      if (fromR === 0 && fromC === 0) rights.b.Q = false;
      if (fromR === 0 && fromC === 7) rights.b.K = false;
    }
  }

  const target = state.board[toR][toC];
  if (target && target.toLowerCase() === 'r'){
    const targetColor = isWhite(target) ? 'w' : 'b';
    if (targetColor === 'w'){
      if (toR === 7 && toC === 0) rights.w.Q = false;
      if (toR === 7 && toC === 7) rights.w.K = false;
    } else {
      if (toR === 0 && toC === 0) rights.b.Q = false;
      if (toR === 0 && toC === 7) rights.b.K = false;
    }
  }
}

function tokenizePgnMoves(pgn){
  const withoutHeaders = pgn.replace(/\[[A-Za-z0-9_]+\s+"[^"]*"\]\s*/g, ' ');
  let withoutComments = '';
  let variationDepth = 0;
  let inBraceComment = false;
  let inLineComment = false;

  for (const ch of withoutHeaders){
    if (inLineComment){
      if (ch === '\n' || ch === '\r'){
        inLineComment = false;
        withoutComments += ' ';
      }
      continue;
    }
    if (inBraceComment){
      if (ch === '}') inBraceComment = false;
      continue;
    }
    if (ch === ';'){
      inLineComment = true;
      continue;
    }
    if (ch === '{'){
      inBraceComment = true;
      continue;
    }
    if (ch === '('){
      variationDepth += 1;
      withoutComments += ' ';
      continue;
    }
    if (ch === ')' && variationDepth > 0){
      variationDepth -= 1;
      withoutComments += ' ';
      continue;
    }
    if (variationDepth > 0) continue;
    withoutComments += ch;
  }
  const tokens = withoutComments
    .replace(/\d+\.\.\./g, ' ')
    .replace(/\d+\./g, ' ')
    .replace(/\$\d+/g, ' ')
    .split(/\s+/)
    .map(t => t.trim())
    .filter(Boolean);
  return tokens;
}

function sanToMoveKey(state, san){
  const fail = (msg) => ({ ok: false, error: msg, moveKey: null });
  if (!san) return fail('Пустой ход в PGN.');

  const cleaned = san.replace(/[+#]+/g, '').replace(/[!?]+/g, '');
  if (/^(1-0|0-1|1\/2-1\/2|\*)$/.test(cleaned)){
    return fail('Достигнут конец партии до окончания решения.');
  }

  if (/^O-O(-O)?$/i.test(cleaned)){
    const isQueenSide = /O-O-O/i.test(cleaned);
    const row = state.active === 'w' ? 7 : 0;
    const kingFromC = 4;
    const kingToC = isQueenSide ? 2 : 6;
    const fromR = row;
    const fromC = kingFromC;
    const toR = row;
    const toC = kingToC;
    const moveKey = buildMoveKey({ fromR, fromC, toR, toC });
    const moveAllowed = isMoveAllowedInState(state, fromR, fromC, toR, toC);
    return moveAllowed ? { ok: true, moveKey } : fail(`Рокировка из PGN невозможна: ${san}`);
  }

  const promotionMatch = cleaned.match(/=([NBRQ])/i);
  const promotionPiece = promotionMatch ? promotionMatch[1].toLowerCase() : null;
  const base = cleaned.replace(/=([NBRQ])/i, '');
  const capture = base.includes('x');

  const pieceLetter = /^[KQRBN]/.test(base) ? base[0] : 'P';
  const rest = pieceLetter === 'P' ? base : base.slice(1);
  const noCaptureRest = rest.replace('x', '');
  const target = noCaptureRest.slice(-2);
  const disambig = noCaptureRest.slice(0, -2);

  const targetC = files.indexOf(target[0]);
  const targetR = ranks.indexOf(target[1]);
  if (targetC === -1 || targetR === -1) return fail(`Не удалось понять целевое поле в ходе ${san}`);

  const legalMoves = [];
  for (let r=0; r<8; r++){
    for (let c=0; c<8; c++){
      const piece = state.board[r][c];
      if (!piece) continue;
      const pieceColor = isWhite(piece) ? 'w' : 'b';
      if (pieceColor !== state.active) continue;
      const normalized = piece.toUpperCase();
      if (pieceLetter === 'P' && normalized !== 'P') continue;
      if (pieceLetter !== 'P' && normalized !== pieceLetter) continue;
      if (!isMoveAllowedInState(state, r, c, targetR, targetC)) continue;
      const promotionNeeded = needsPromotion(piece, targetR);
      const moveKey = buildMoveKey({ fromR: r, fromC: c, toR: targetR, toC: targetC, promotionPiece: promotionPiece || undefined });
      const enPassantCapture =
        normalized === 'P' &&
        Math.abs(targetC - c) === 1 &&
        !state.board[targetR][targetC] &&
        typeof state.enPassant === 'string' &&
        state.enPassant !== '-' &&
        files.indexOf(state.enPassant[0]) === targetC &&
        ranks.indexOf(state.enPassant[1]) === targetR;
      const moveCaptures = Boolean(state.board[targetR][targetC]) || enPassantCapture;
      if (capture && !moveCaptures) continue;
      if (!capture && moveCaptures && pieceLetter === 'P') continue;
      if (disambig){
        if (disambig.length === 2){
          if (files.indexOf(disambig[0]) !== c) continue;
          if (ranks.indexOf(disambig[1]) !== r) continue;
        } else if (/[a-h]/.test(disambig)){
          if (files.indexOf(disambig) !== c) continue;
        } else if (/[1-8]/.test(disambig)){
          if (ranks.indexOf(disambig) !== r) continue;
        }
      }
      if (promotionNeeded && !promotionPiece) continue;
      legalMoves.push({ fromR: r, fromC: c, toR: targetR, toC: targetC, promotionPiece: promotionPiece || null, moveKey });
    }
  }

  if (!legalMoves.length) return fail(`Не найден допустимый ход для SAN: ${san}`);
  if (legalMoves.length > 1) return fail(`Ход неоднозначен в SAN: ${san}`);
  const move = legalMoves[0];
  return { ok: true, moveKey: move.moveKey, move };
}

function parseSolutionMovesFromPgn(pgn, startFen = null){
  const fail = (msg) => ({ moves: [], error: msg, finalFen: null });
  if (!pgn) return fail('В ответе задачи нет PGN с решением.');

  const fenFromTag = (pgn.match(/\[FEN\s+"([^"]+)"\]/i) || [])[1];
  const initialFen = fenFromTag || startFen || START_FEN;
  const tokens = tokenizePgnMoves(pgn);

  if (typeof Chess === 'function'){
    try{
      const chess = new Chess(initialFen);
      const moves = [];
      for (const token of tokens){
        if (/^(1-0|0-1|1\/2-1\/2|\*)$/.test(token)) break;
        let moved = null;
        try{
          moved = chess.move(token, { sloppy: true });
        } catch (_) {
          moved = null;
        }
        if (!moved){
          try{
            moved = chess.move(token);
          } catch (_) {
            moved = null;
          }
        }
        if (!moved){
          return fail(`Не найден допустимый ход для SAN: ${token}`);
        }
        const fromC = files.indexOf(moved.from[0]);
        const fromR = ranks.indexOf(moved.from[1]);
        const toC = files.indexOf(moved.to[0]);
        const toR = ranks.indexOf(moved.to[1]);
        if ([fromC, fromR, toC, toR].some(v => v === -1)){
          return fail(`Не удалось преобразовать SAN в ход: ${token}`);
        }
        moves.push(
          buildMoveKey({
            fromR,
            fromC,
            toR,
            toC,
            promotionPiece: moved.promotion || null
          })
        );
      }
      if (!moves.length) return fail('PGN не содержит ходов решения.');
      return { moves, error: null, finalFen: chess.fen() };
    } catch (err){
      console.warn('Fallback to internal SAN parser', err);
    }
  }

  let state = stateFromFen(initialFen);
  const moves = [];
  for (const token of tokens){
    if (/^(1-0|0-1|1\/2-1\/2|\*)$/.test(token)) break;
    const parsed = sanToMoveKey(state, token);
    if (!parsed.ok){
      return fail(parsed.error);
    }
    moves.push(parsed.moveKey);
    applyMoveToState(state, parsed.move);
  }
  if (!moves.length) return fail('PGN не содержит ходов решения.');
  return { moves, error: null, finalFen: stateToFen(state) };
}

function coordToNotation(r, c){
  return `${files[c]}${ranks[r]}`;
}

function buildMoveKey({ fromR, fromC, toR, toC, promotionPiece = null }){
  const promo = promotionPiece ? promotionPiece.toLowerCase() : '';
  return `${coordToNotation(fromR, fromC)}${coordToNotation(toR, toC)}${promo}`;
}

function parseMoveKey(moveKey){
  const match = moveKey.match(/^([a-h])([1-8])([a-h])([1-8])([nbrqNBRQ])?$/);
  if (!match) return null;
  const [, fromFile, fromRank, toFile, toRank, promo = ''] = match;
  const fromC = files.indexOf(fromFile);
  const toC = files.indexOf(toFile);
  const fromR = ranks.indexOf(fromRank);
  const toR = ranks.indexOf(toRank);
  if ([fromC, toC, fromR, toR].some(v => v === -1)) return null;
  return { fromR, fromC, toR, toC, promotionPiece: promo || null };
}

function resetPuzzleProgress(){
  puzzleMoveIndex = 0;
  puzzleSolved = false;
  updatePuzzleFeedback('idle');
}

function restartCurrentPuzzle(){
  cancelPendingAutoOpponentMove();
  puzzleSolved = false;
  puzzleMoveIndex = 0;
  puzzleLockedAfterError = false;
  closePuzzleOverlay();
  if (puzzleStartFen){
    loadPositionFromFen(puzzleStartFen);
  } else {
    resetSelection();
    render();
  }
  updatePuzzleFeedback('info', 'Задача перезапущена.');
}

function updatePuzzleFeedback(state, message = '', options = {}){
  if (!puzzleFeedbackEl) return;
  if (!options.preserveCooldownTimer) stopRandomPuzzleCooldownTimer();
  closePuzzleOverlay();
  puzzleFeedbackEl.className = 'puzzle-feedback';
  puzzleFeedbackEl.innerHTML = '';

  const wrapper = document.createElement('div');
  wrapper.className = 'puzzle-feedback-row';
  const extraRowClasses = String(options.rowClass || '').split(/\s+/).filter(Boolean);
  if (extraRowClasses.length) wrapper.classList.add(...extraRowClasses);
  const shouldRenderRow = state !== 'solved';

  const icon = document.createElement('span');
  icon.className = 'puzzle-indicator';

  const text = document.createElement('span');
  text.className = 'puzzle-feedback-text';

  let overlayTitle = '';
  let overlaySubtitle = options.overlaySubtitle || '';
  let overlayActions = Array.isArray(options.actions) ? options.actions : [];
  let overlayRating = options.overlayRating ?? 0;

  if (state === 'correct'){
    icon.textContent = '✓';
    wrapper.classList.add('success');
    text.textContent = message || 'Ход верный.';
  } else if (state === 'wrong'){
    icon.textContent = '✕';
    wrapper.classList.add('error');
    const retryMessage = message || 'Попробуй ещё раз';
    text.textContent = retryMessage;
    overlayTitle = options.overlayTitle || 'Попробуй ещё раз';
    overlaySubtitle = options.overlaySubtitle || 'Этот ход не решает задачу';
    if (!overlayActions.length){
      overlayActions = [
        createActionButton('Решить заново', 'promotion-btn', () => {
          resetPuzzleBoardToStart();
          closePuzzleOverlay();
        })
      ];
    }
  } else if (state === 'error'){
    icon.textContent = '✕';
    wrapper.classList.add('error');
    text.textContent = message || 'Не удалось проверить задачу.';
  } else if (state === 'info'){
    icon.textContent = '•';
    wrapper.classList.add('info');
    text.textContent = message || '';
  } else if (state === 'solved'){
    icon.textContent = '✓';
    wrapper.classList.add('success', 'solved');
    text.textContent = message || '';
    overlayTitle = options.overlayTitle || message || 'Задача решена';
    overlayRating = options.overlayRating ?? calculatePuzzleStarRating();
  } else {
    return;
  }

  if (shouldRenderRow){
    if (!options.hideIcon) wrapper.prepend(icon);
    wrapper.append(text);
  }

  if (shouldRenderRow){
    puzzleFeedbackEl.appendChild(wrapper);
  }

  if (overlayTitle || overlayActions.length){
    openPuzzleOverlay({
      title: overlayTitle || text.textContent,
      subtitle: overlaySubtitle,
      actions: overlayActions,
      variant: state === 'solved' ? 'solved' : '',
      rating: overlayRating
    });
  }
}

function createActionButton(text, className, handler){
  const btn = document.createElement('button');
  btn.type = 'button';
  btn.className = className || 'promotion-btn';
  btn.textContent = text;
  btn.addEventListener('click', handler);
  return btn;
}

function requestBonusTasks(){
  activateBonusTasks();
  toggleBonusPanel(false);
  if (!puzzleLoading){
    fetchRandomPuzzle();
  }
}

function finishForToday(){
  markDayDone();
  toggleBonusPanel(false);
  updatePuzzleFeedback('info', 'На сегодня всё. Новые задачи будут в 07:00 Мск.');
}

function buildSolvedActions(){
  const actions = [];
  const quota = getQuotaInfo();
  if (quota.bonusAvailable){
    actions.push(createActionButton('+2 бонусные задачи', 'promotion-btn cta-primary', () => {
      closePuzzleOverlay();
      requestBonusTasks();
    }));
    actions.push(createActionButton('Готово на сегодня', 'promotion-btn cta-secondary', () => {
      closePuzzleOverlay();
      finishForToday();
    }));
  } else if (!quota.blocked && quota.remaining > 0){
    actions.push(createActionButton('Новая задача', 'promotion-btn', () => {
      closePuzzleOverlay();
      fetchRandomPuzzle();
    }));
  }
  return actions;
}

function resetPuzzleBoardToStart(){
  if (!puzzleStartFen) return;
  cancelPendingAutoOpponentMove();
  loadPositionFromFen(puzzleStartFen);
}

function isAtSolutionPosition(){
  if (!puzzleSolutionTargetFen) return false;
  const expectedPlacement = puzzleSolutionTargetFen.split(' ')[0];
  const currentPlacement = boardToFen(boardState).split(' ')[0];
  return expectedPlacement === currentPlacement;
}

function finalizePuzzleSolved(message = ''){
  puzzleLockedAfterError = false;
  puzzleSolved = true;
  puzzleMoveIndex = puzzleSolutionMoves.length;
  recordPuzzleSolved();
  const actions = buildSolvedActions();
  const finalMessage = message || (getQuotaInfo().state.solved === 1 ? 'Первая задача готова!' : 'Задача решена.');
  updatePuzzleFeedback('solved', finalMessage, { actions, overlayRating: calculatePuzzleStarRating() });
  updatePuzzleStatus();
  trackMiniAppEvent('puzzle_completed', {
    title: puzzleData?.title || '',
    url: puzzleData?.url || '',
    rating: calculatePuzzleStarRating(),
    errors: puzzleErrorCount
  });
}

function ensureSolvedFeedbackVisible(message = 'Задача решена.'){
  if (!puzzleSolved || !puzzleFeedbackEl) return;
  const alreadyShown = puzzleFeedbackEl.querySelector('.puzzle-feedback-row.solved');
  if (alreadyShown) return;
  updatePuzzleFeedback('solved', message, { actions: buildSolvedActions(), overlayRating: calculatePuzzleStarRating() });
}

function verifyPuzzleMove(moveKey){
  if (!puzzleMode || !puzzleSolutionMoves.length || puzzleSolved) return true;

  const expectedColor = getExpectedMoveColor(puzzleMoveIndex);
  if (activeColor !== expectedColor) return false;

  const expectedMove = puzzleSolutionMoves[puzzleMoveIndex];
  const isPlayerMove = activeColor === puzzlePlayerColor;
  if (moveKey === expectedMove){
    puzzleLockedAfterError = false;
    puzzleMoveIndex += 1;
    if (puzzleMoveIndex >= puzzleSolutionMoves.length){
      const parsedMove = parseMoveKey(moveKey);
      const stateSnapshot = cloneState({
        board: cloneBoard(boardState),
        active: activeColor,
        castling: JSON.parse(JSON.stringify(castlingRights)),
        enPassant: enPassantTarget
      });
      if (parsedMove){
        applyMoveToState(stateSnapshot, parsedMove);
      }
      const expectedPlacement = (puzzleSolutionTargetFen || '').split(' ')[0];
      const finalPlacement = stateToFen(stateSnapshot).split(' ')[0];
      if (expectedPlacement && expectedPlacement !== finalPlacement){
        updatePuzzleFeedback('error', 'Финальная позиция не совпадает с тем, что записано в PGN.');
        puzzleMoveIndex -= 1;
        return false;
      }
      finalizePuzzleSolved('Задача решена.');
    } else {
      const who = isPlayerMove ? 'Ваш ход принят' : 'Соперник ответил';
      updatePuzzleFeedback('correct', `${who}: ${moveKey}. Ждем следующий ход.`);
    }
    return true;
  }

  puzzleSolved = false;
  puzzleMoveIndex = 0;
  puzzleLockedAfterError = false;
  puzzleErrorCount += 1;
  resetPuzzleBoardToStart();
  updatePuzzleFeedback('wrong', 'Попробуй ещё раз');
  persistPuzzleState();
  return false;
}

function updateCastlingRights(fromR, fromC, toR, toC, piece){
  const pieceColor = isWhite(piece) ? 'w' : 'b';
  if (piece.toLowerCase() === 'k'){
    castlingRights[pieceColor].K = false;
    castlingRights[pieceColor].Q = false;
  }
  if (piece.toLowerCase() === 'r'){
    if (pieceColor === 'w'){
      if (fromR === 7 && fromC === 0) castlingRights.w.Q = false;
      if (fromR === 7 && fromC === 7) castlingRights.w.K = false;
    } else {
      if (fromR === 0 && fromC === 0) castlingRights.b.Q = false;
      if (fromR === 0 && fromC === 7) castlingRights.b.K = false;
    }
  }

  const target = boardState[toR][toC];
  if (target && target.toLowerCase() === 'r'){
    const targetColor = isWhite(target) ? 'w' : 'b';
    if (targetColor === 'w'){
      if (toR === 7 && toC === 0) castlingRights.w.Q = false;
      if (toR === 7 && toC === 7) castlingRights.w.K = false;
    } else {
      if (toR === 0 && toC === 0) castlingRights.b.Q = false;
      if (toR === 0 && toC === 7) castlingRights.b.K = false;
    }
  }
}

function needsPromotion(piece, toR){
  if (piece === 'P' && toR === 0) return true;
  if (piece === 'p' && toR === 7) return true;
  return false;
}

function applyMove({ fromR, fromC, toR, toC, piece, promotionPiece = null, animate = true }){
  const moveKey = buildMoveKey({ fromR, fromC, toR, toC, promotionPiece });
  const isUserMove = !puzzleMode || activeColor === puzzlePlayerColor;
  if (!verifyPuzzleMove(moveKey)){
    return;
  }

  const fenBefore = boardToFen(boardState);
  const pieceToPlace = promotionPiece || piece;
  const movingPieceSize = animate ? getPieceRenderSize(fromR, fromC) : null;
  updateCastlingRights(fromR, fromC, toR, toC, piece);
  const isPawn = piece && piece.toLowerCase() === 'p';
  const isEnPassantCapture =
    isPawn &&
    fromC !== toC &&
    !boardState[toR][toC] &&
    typeof enPassantTarget === 'string' &&
    enPassantTarget !== '-' &&
    files.indexOf(enPassantTarget[0]) === toC &&
    ranks.indexOf(enPassantTarget[1]) === toR;

  if (isCastlingMove(piece, fromR, fromC, toR, toC)){
    const isKingSide = toC > fromC;
    const rookFromC = isKingSide ? 7 : 0;
    const rookToC = isKingSide ? 5 : 3;
    const rookSize = animate ? getPieceRenderSize(fromR, rookFromC) : null;
    pendingMoveAnimations = animate ? [
      { fromR, fromC, toR, toC, piece, size: movingPieceSize },
      { fromR, fromC: rookFromC, toR: fromR, toC: rookToC, piece: isWhite(piece) ? 'R' : 'r', size: rookSize }
    ] : [];
    boardState[fromR][fromC] = '';
    boardState[toR][toC] = piece;
    boardState[fromR][rookFromC] = '';
    boardState[fromR][rookToC] = isWhite(piece) ? 'R' : 'r';
  } else {
    pendingMoveAnimations = animate ? [{ fromR, fromC, toR, toC, piece: pieceToPlace, size: movingPieceSize }] : [];
    if (isEnPassantCapture){
      boardState[fromR][toC] = '';
    }
    boardState[fromR][fromC] = '';
    boardState[toR][toC] = pieceToPlace;
  }

  enPassantTarget = '-';
  if (isPawn && Math.abs(toR - fromR) === 2){
    const epR = (fromR + toR) / 2;
    enPassantTarget = coordToNotation(epR, fromC);
  }
  activeColor = activeColor === 'w' ? 'b' : 'w';
  const fenAfter = boardToFen(boardState);
  recordMoveToHistory({ fromR, fromC, toR, toC, promotionPiece, fenBefore, fenAfter });
  if (isUserMove){
    trackMiniAppEvent('move_made', {
      move: moveKey,
      from: `${files[fromC]}${ranks[fromR]}`,
      to: `${files[toC]}${ranks[toR]}`,
      promotion: promotionPiece || '',
      puzzle_mode: puzzleMode
    });
  }
  playMoveAudio();
  resetSelection();
  render();
  if (!puzzleSolved && isAtSolutionPosition()){
    finalizePuzzleSolved('Позиция решения достигнута.');
  }
  attemptAutoOpponentMove();
  persistPuzzleState();
}

function handlePromotionChoice(pieceCode){
  if (!promotionState) return;
  const { fromR, fromC, toR, toC, piece } = promotionState;
  const color = isWhite(piece) ? 'w' : 'b';
  const promotionPiece = color === 'w' ? pieceCode.toUpperCase() : pieceCode;
  closePromotionDialog();
  promotionState = null;
  applyMove({ fromR, fromC, toR, toC, piece, promotionPiece });
}

function cancelPendingAutoOpponentMove(){
  autoOpponentMoveNonce += 1;
  if (autoOpponentMoveTimeoutId !== null){
    clearTimeout(autoOpponentMoveTimeoutId);
    autoOpponentMoveTimeoutId = null;
  }
}

function performMove(fromR, fromC, toR, toC, options = {}){
  if (puzzleLoading) return;
  if (!isMoveAllowed(fromR, fromC, toR, toC)) return;
  const piece = boardState[fromR][fromC];
  const { animate = true } = options;
  if (needsPromotion(piece, toR)){
    promotionState = { fromR, fromC, toR, toC, piece };
    openPromotionDialog(isWhite(piece) ? 'w' : 'b');
    return;
  }
  applyMove({ fromR, fromC, toR, toC, piece, animate });
}

function attemptAutoOpponentMove(){
  if (puzzleLockedAfterError) return;
  if (!puzzleMode || puzzleSolved) return;
  if (!puzzleSolutionMoves.length) return;
  if (puzzleMoveIndex >= puzzleSolutionMoves.length) return;
  if (activeColor === puzzlePlayerColor) return;
  cancelPendingAutoOpponentMove();

  const moveKey = puzzleSolutionMoves[puzzleMoveIndex];
  const parsed = parseMoveKey(moveKey);
  if (!parsed) return;

  updatePuzzleFeedback('info', `Соперник готовит ответ: ${moveKey}`);

  const { fromR, fromC, toR, toC, promotionPiece } = parsed;
  const piece = boardState[fromR]?.[fromC];
  if (!piece) return;
  if ((activeColor === 'w' && isBlack(piece)) || (activeColor === 'b' && isWhite(piece))) return;

  const promoPiece = promotionPiece
    ? (activeColor === 'w' ? promotionPiece.toUpperCase() : promotionPiece.toLowerCase())
    : null;
  const moveNonce = autoOpponentMoveNonce;

  autoOpponentMoveTimeoutId = setTimeout(() => {
    autoOpponentMoveTimeoutId = null;
    if (moveNonce !== autoOpponentMoveNonce) return;
    if (!puzzleMode || puzzleSolved || puzzleLockedAfterError) return;
    if (puzzleMoveIndex >= puzzleSolutionMoves.length) return;
    if (puzzleSolutionMoves[puzzleMoveIndex] !== moveKey) return;
    if (activeColor === puzzlePlayerColor) return;
    const livePiece = boardState[fromR]?.[fromC];
    if (!livePiece) return;
    if ((activeColor === 'w' && isBlack(livePiece)) || (activeColor === 'b' && isWhite(livePiece))) return;
    applyMove({ fromR, fromC, toR, toC, piece: livePiece, promotionPiece: promoPiece });
  }, 200);
}

function updateCoordinates(){
  const files = getDisplayFiles();
  const ranks = getDisplayRanks();
  if (filesBottomEl) filesBottomEl.innerHTML = files.map(f => `<span>${f}</span>`).join('');
  if (ranksLeftEl) ranksLeftEl.innerHTML = ranks.map(r => `<span>${r}</span>`).join('');
}

function getSquareElement(r, c){
  if (!boardEl) return null;
  const display = coordToDisplay(r, c);
  return boardEl.querySelector(`.sq[data-dr="${display.r}"][data-dc="${display.c}"]`);
}

function refreshBoardSelectionHighlights(){
  if (!boardEl || !boardEl.children.length) return false;
  boardEl.querySelectorAll('.sq.selected').forEach(el => el.classList.remove('selected'));
  boardEl.querySelectorAll('.move-dot, .capture-ring').forEach(el => el.remove());

  if (selectedSquare){
    getSquareElement(selectedSquare.r, selectedSquare.c)?.classList.add('selected');
  }

  for (const moveInfo of highlightedMoves){
    const sq = getSquareElement(moveInfo.r, moveInfo.c);
    if (!sq) continue;
    const marker = document.createElement('div');
    marker.className = moveInfo.capture ? 'capture-ring' : 'move-dot';
    sq.appendChild(marker);
  }
  return true;
}

function getPieceRenderSize(r, c){
  const sq = getSquareElement(r, c);
  if (!sq) return null;
  const pieceEl = sq.querySelector('.piece img') || sq.querySelector('.piece');
  if (!pieceEl) return null;
  const rect = pieceEl.getBoundingClientRect();
  if (!rect.width || !rect.height) return null;
  return { width: rect.width, height: rect.height };
}

function createPieceGhostElement(sourceEl){
  const sourceImg = sourceEl?.querySelector?.('img');
  if (!sourceImg) return null;
  const rect = sourceImg.getBoundingClientRect();
  if (!rect.width || !rect.height) return null;

  const ghost = document.createElement('div');
  ghost.className = 'drag-ghost drag-ghost-active';
  if (sourceEl.classList.contains('piece-symbol')){
    ghost.classList.add('piece-symbol', sourceEl.classList.contains('white') ? 'white' : 'black');
    ghost.dataset.pieceSymbol = sourceEl.dataset.pieceSymbol;
  }
  ghost.style.width = `${rect.width}px`;
  ghost.style.height = `${rect.height}px`;

  const ghostImg = sourceImg.cloneNode(true);
  ghostImg.draggable = false;
  ghost.appendChild(ghostImg);
  return ghost;
}

function hyperbolicEase(t){
  if (t <= 0) return 0;
  if (t >= 1) return 1;
  return (t * (1 + HYPERBOLIC_EASE_FACTOR)) / (t + HYPERBOLIC_EASE_FACTOR);
}

function animatePieceMove({ fromR, fromC, toR, toC, piece, size }){
  if (!boardEl) return;
  const fromSq = getSquareElement(fromR, fromC);
  const toSq = getSquareElement(toR, toC);
  if (!fromSq || !toSq) return;

  const toPieceEl = toSq.querySelector('.piece');
  if (!toPieceEl) return;

  const boardRect = boardEl.getBoundingClientRect();
  const fromRect = fromSq.getBoundingClientRect();
  const toRect = toSq.getBoundingClientRect();
  const isPieceBlack = isBlack(piece);

  const mover = document.createElement('div');
  mover.className = `piece piece-moving ${isPieceBlack ? 'black' : 'white'}`;

  const img = document.createElement('img');
  img.alt = '';
  img.decoding = 'async';
  img.loading = 'eager';
  img.src = isPieceBlack ? (BLACK_SVG[piece] || '') : (WHITE_SVG[piece] || '');
  img.draggable = false;
  mover.appendChild(img);

  const fallbackSize = getPieceRenderSize(toR, toC);
  const width = size?.width || fallbackSize?.width || toRect.width;
  const height = size?.height || fallbackSize?.height || toRect.height;
  const fromLeft = fromRect.left + (fromRect.width - width) / 2;
  const fromTop = fromRect.top + (fromRect.height - height) / 2;
  const toLeft = toRect.left + (toRect.width - width) / 2;
  const toTop = toRect.top + (toRect.height - height) / 2;

  mover.style.left = `${fromLeft - boardRect.left}px`;
  mover.style.top = `${fromTop - boardRect.top}px`;
  mover.style.width = `${width}px`;
  mover.style.height = `${height}px`;

  toPieceEl.style.visibility = 'hidden';
  boardEl.appendChild(mover);

  const dx = toLeft - fromLeft;
  const dy = toTop - fromTop;
  const distance = Math.hypot(dx, dy);
  const duration = Math.min(
    MOVE_ANIMATION_MAX_MS,
    Math.max(MOVE_ANIMATION_MIN_MS, distance / MOVE_ANIMATION_PX_PER_MS)
  );
  let rafId = null;
  let cleanedUp = false;

  const cleanup = () => {
    if (cleanedUp) return;
    cleanedUp = true;
    if (rafId !== null) cancelAnimationFrame(rafId);
    mover.remove();
    toPieceEl.style.visibility = '';
  };

  const start = performance.now();
  const step = (now) => {
    const t = Math.min((now - start) / duration, 1);
    const eased = hyperbolicEase(t);
    mover.style.transform = `translate3d(${dx * eased}px, ${dy * eased}px, 0)`;
    if (t < 1){
      rafId = requestAnimationFrame(step);
    } else {
      cleanup();
    }
  };

  rafId = requestAnimationFrame(step);
  window.setTimeout(() => {
    if (document.body.contains(mover)) cleanup();
  }, duration + 120);
}

function runPendingMoveAnimations(){
  if (!pendingMoveAnimations.length) return;
  pendingMoveAnimations = [];
}

function ensureRenderableBoardState(){
  const validRows = Array.isArray(boardState)
    && boardState.length === 8
    && boardState.every(row => Array.isArray(row) && row.length === 8);
  if (validRows) return;
  console.warn('Board state is invalid, resetting to empty board');
  boardState = fenToBoard(START_FEN);
  activeColor = 'w';
  castlingRights = { w: { K: false, Q: false }, b: { K: false, Q: false } };
  enPassantTarget = '-';
}

function renderFallbackBoard(){
  if (!boardEl) return;
  const palette = getActiveBoardPalette();
  boardEl.innerHTML = '';
  for (let dr=0; dr<8; dr++){
    for (let dc=0; dc<8; dc++){
      const sq = document.createElement('div');
      sq.className = 'sq ' + (((dr + dc) % 2 === 0) ? 'light' : 'dark');
      sq.style.backgroundColor = ((dr + dc) % 2 === 0) ? palette.light : palette.dark;
      sq.dataset.dr = String(dr);
      sq.dataset.dc = String(dc);
      boardEl.appendChild(sq);
    }
  }
}

function render(){
  if (!boardEl) return false;
  try {
    ensureRenderableBoardState();
    boardEl.innerHTML = '';
    updateCoordinates();
    const palette = getActiveBoardPalette();
    const whiteKingPos = getKingPosition(boardState, 'w');
    const blackKingPos = getKingPosition(boardState, 'b');
    const whiteInCheck = whiteKingPos && isKingInCheck(boardState, 'w');
    const blackInCheck = blackKingPos && isKingInCheck(boardState, 'b');
    let pieceAppearIndex = 0;
    const shouldAnimatePieces = initialPieceRevealPending;
    for (let dr=0; dr<8; dr++){
      for (let dc=0; dc<8; dc++){
        const { r, c } = displayToCoord(dr, dc);
        const piece = boardState[r][c];

        const sq = document.createElement('div');
        sq.className = 'sq ' + (((dr+dc)%2===0) ? 'light' : 'dark');
        sq.style.backgroundColor = ((dr + dc) % 2 === 0) ? palette.light : palette.dark;
        sq.dataset.dr = String(dr);
        sq.dataset.dc = String(dc);

      if (selectedSquare && selectedSquare.r === r && selectedSquare.c === c){
        sq.classList.add('selected');
      }

      if ((whiteInCheck && whiteKingPos && whiteKingPos.r === r && whiteKingPos.c === c) || (blackInCheck && blackKingPos && blackKingPos.r === r && blackKingPos.c === c)){
        sq.classList.add('king-check');
      }

      if (piece){
        const p = document.createElement('div');
        const isPieceBlack = isBlack(piece);
        p.className = 'piece ' + (isPieceBlack ? 'black' : 'white');
        if (shouldAnimatePieces){
          p.classList.add('piece-appear');
          p.style.animationDelay = `${pieceAppearIndex * PIECE_APPEAR_DELAY_MS}ms`;
          pieceAppearIndex += 1;
        }

        const img = document.createElement('img');
        img.alt = '';
        img.decoding = 'async';
        img.loading = 'eager';
        img.draggable = false; // keep drag handling on container
        // Show a playable symbol immediately, even while the sprite is loading.
        p.dataset.pieceSymbol = ({K:'♔',Q:'♕',R:'♖',B:'♗',N:'♘',P:'♙',k:'♚',q:'♛',r:'♜',b:'♝',n:'♞',p:'♟'})[piece];
        p.classList.add('piece-symbol');
        img.addEventListener('load', () => p.classList.remove('piece-symbol'));
        img.addEventListener('error', () => {
          const fallback = PIECE_SETS.classic[isPieceBlack ? 'black' : 'white'][piece];
          if (img.getAttribute('src') !== fallback){
            img.src = fallback;
          }
        });
        img.src = isPieceBlack ? (BLACK_SVG[piece] || '') : (WHITE_SVG[piece] || '');
        if (img.complete && img.naturalWidth) p.classList.remove('piece-symbol');
        p.appendChild(img);

        p.draggable = false;
        p.dataset.fromR = String(r);
        p.dataset.fromC = String(c);
        p.addEventListener('click', onPieceClick);
        p.addEventListener('pointerdown', onPointerDownManual);
        sq.appendChild(p);
      }

      const moveInfo = highlightedMoves.find(m => m.r === r && m.c === c);
      if (moveInfo){
        if (moveInfo.capture){
          const ring = document.createElement('div');
          ring.className = 'capture-ring';
          sq.appendChild(ring);
        } else {
          const dot = document.createElement('div');
          dot.className = 'move-dot';
          sq.appendChild(dot);
        }
      }

      sq.addEventListener('dragover', onDragOver);
      sq.addEventListener('dragleave', onDragLeave);
      sq.addEventListener('drop', onDrop);
      sq.addEventListener('click', onSquareClick);

      boardEl.appendChild(sq);
    }
  }

  runPendingMoveAnimations();

  if (initialPieceRevealPending && pieceAppearIndex > 0){
    initialPieceRevealPending = false;
    markPiecesRevealComplete();
  }

  if (fenOutEl){
    fenOutEl.textContent = boardToFen(boardState);
  }
    updateStatus();
    updatePuzzleStatus();
    return true;
  } catch (err) {
    console.warn('Board render failed, drawing fallback board', err);
    renderFallbackBoard();
    return false;
  }
}

let dragFrom = null; // {r,c}
let manualDrag = null; // { fromR, fromC, pointerId, ghost, originEl }
let manualDragActive = false;

function getSquareFromPoint(clientX, clientY){
  const rect = boardEl.getBoundingClientRect();
  if (clientX < rect.left || clientX > rect.right || clientY < rect.top || clientY > rect.bottom){
    return null;
  }
  const cellSize = rect.width / 8;
  const dr = Math.floor((clientY - rect.top) / cellSize);
  const dc = Math.floor((clientX - rect.left) / cellSize);
  const { r, c } = displayToCoord(dr, dc);
  return { r, c, dr, dc };
}

function stopManualDrag(){
  manualDragActive = false;
  if (manualDrag){
    manualDrag.originEl?.classList?.remove('dragging');
    if (manualDrag.ghost?.remove) manualDrag.ghost.remove();
    manualDrag = null;
  }
  window.removeEventListener('pointermove', onPointerMoveManual);
  window.removeEventListener('pointerup', onPointerUpManual);
  window.removeEventListener('pointercancel', onPointerCancelManual);
}

function onPointerDownManual(e){
  if (puzzleLoading) return;
  const pointerType = e.pointerType || 'mouse';
  if (pointerType === 'mouse' && e.button !== 0) return;

  if (puzzleMode && puzzleLockedAfterError){
    updatePuzzleFeedback('wrong', 'Возьмите новую задачу, чтобы продолжить.');
    return;
  }

  if (puzzleMode && !puzzleSolved && activeColor !== puzzlePlayerColor){
    return;
  }

  const fromR = Number(e.currentTarget.dataset.fromR);
  const fromC = Number(e.currentTarget.dataset.fromC);
  const piece = boardState[fromR][fromC];
  if ((activeColor === 'w' && isBlack(piece)) || (activeColor === 'b' && isWhite(piece))){
    return;
  }

  const ghost = createPieceGhostElement(e.currentTarget);
  if (!ghost) return;
  document.body.appendChild(ghost);

  manualDragActive = true;
  e.currentTarget.classList.add('dragging');
  manualDrag = {
    fromR,
    fromC,
    pointerId: e.pointerId,
    ghost,
    originEl: e.currentTarget,
    startX: e.clientX,
    startY: e.clientY,
    moved: false
  };

  const moveGhost = () => {
    ghost.style.left = `${e.clientX}px`;
    ghost.style.top = `${e.clientY}px`;
  };
  moveGhost();

  window.addEventListener('pointermove', onPointerMoveManual);
  window.addEventListener('pointerup', onPointerUpManual);
  window.addEventListener('pointercancel', onPointerCancelManual);
  e.preventDefault();
}

function onPointerMoveManual(e){
  if (!manualDrag || e.pointerId !== manualDrag.pointerId) return;
  const { ghost, startX, startY } = manualDrag;
  ghost.style.left = `${e.clientX}px`;
  ghost.style.top = `${e.clientY}px`;

  if (!manualDrag.moved){
    const dx = Math.abs(e.clientX - startX);
    const dy = Math.abs(e.clientY - startY);
    manualDrag.moved = dx + dy > 6;
  }

  const sq = getSquareFromPoint(e.clientX, e.clientY);
  document.querySelectorAll('.sq.drop').forEach(el => el.classList.remove('drop'));
  if (sq){
    const selector = `.sq[data-dr="${sq.dr}"][data-dc="${sq.dc}"]`;
    document.querySelector(selector)?.classList.add('drop');
  }
}

function onPointerUpManual(e){
  if (!manualDrag || e.pointerId !== manualDrag.pointerId) return;
  const { fromR, fromC, originEl, moved } = manualDrag;
  const targetSq = getSquareFromPoint(e.clientX, e.clientY);
  stopManualDrag();
  document.querySelectorAll('.sq.drop').forEach(el => el.classList.remove('drop'));

  if (originEl){
    originEl.classList.remove('dragging');
  }

  if (!targetSq){
    if (!moved){
      handleSquareTap(fromR, fromC);
    }
    return;
  }

  if (!moved){
    handleSquareTap(targetSq.r, targetSq.c);
    return;
  }

  const piece = boardState[fromR][fromC];
  if (!piece) return;
  if ((activeColor === 'w' && isBlack(piece)) || (activeColor === 'b' && isWhite(piece))){
    return;
  }

  performMove(fromR, fromC, targetSq.r, targetSq.c, { animate: false });
}

function onPointerCancelManual(e){
  if (!manualDrag || e.pointerId !== manualDrag.pointerId) return;
  stopManualDrag();
  document.querySelectorAll('.sq.drop').forEach(el => el.classList.remove('drop'));
}

function onDragStart(e){
  const fromR = Number(e.target.dataset.fromR);
  const fromC = Number(e.target.dataset.fromC);
  const piece = boardState[fromR][fromC];
  if (puzzleMode && puzzleLockedAfterError){
    updatePuzzleFeedback('wrong', 'Возьмите новую задачу, чтобы продолжить.');
    e.preventDefault();
    return;
  }
  if (puzzleMode && !puzzleSolved && activeColor !== puzzlePlayerColor){
    e.preventDefault();
    return;
  }
  if ((activeColor === 'w' && isBlack(piece)) || (activeColor === 'b' && isWhite(piece))){
    e.preventDefault();
    return;
  }

  dragFrom = { r: fromR, c: fromC };
  e.dataTransfer.setData('text/plain', JSON.stringify(dragFrom));
  e.dataTransfer.effectAllowed = 'move';

  // Drag image: only the piece (not a full-square ghost).
  const ghost = e.target.cloneNode(true);
  ghost.style.position = 'absolute';
  ghost.style.top = '-9999px';
  ghost.style.left = '-9999px';
  ghost.style.width = 'auto';
  ghost.style.height = 'auto';
  ghost.style.background = 'transparent';
  ghost.style.padding = '0';
  ghost.style.margin = '0';
  document.body.appendChild(ghost);

  const x = ghost.offsetWidth / 2;
  const y = ghost.offsetHeight / 2;
  if (e.dataTransfer.setDragImage) e.dataTransfer.setDragImage(ghost, x, y);

  setTimeout(() => ghost.remove(), 0);
}

function onDragEnd(){
  dragFrom = null;
  document.querySelectorAll('.sq.drop').forEach(el => el.classList.remove('drop'));
}

function onPieceClick(e){
  e.stopPropagation();
  if (manualDragActive) return;
  const fromR = Number(e.currentTarget.dataset.fromR);
  const fromC = Number(e.currentTarget.dataset.fromC);
  handleSquareTap(fromR, fromC);
}

function onSquareClick(e){
  const dr = Number(e.currentTarget.dataset.dr);
  const dc = Number(e.currentTarget.dataset.dc);
  const { r, c } = displayToCoord(dr, dc);
  handleSquareTap(r, c);
}

function onDragOver(e){
  e.preventDefault();
  e.currentTarget.classList.add('drop');
  e.dataTransfer.dropEffect = 'move';
}

function onDragLeave(e){
  e.currentTarget.classList.remove('drop');
}

function onDrop(e){
  e.preventDefault();
  e.currentTarget.classList.remove('drop');

  if (puzzleMode && !puzzleSolved && activeColor !== puzzlePlayerColor){
    return;
  }

  let from;
  try{
    from = JSON.parse(e.dataTransfer.getData('text/plain'));
  } catch {
    from = dragFrom;
  }
  if (!from) return;

  const dr = Number(e.currentTarget.dataset.dr);
  const dc = Number(e.currentTarget.dataset.dc);
  const { r: toR, c: toC } = displayToCoord(dr, dc);

  const piece = boardState[from.r][from.c];
  if (!piece) return;

  if ((activeColor === 'w' && isBlack(piece)) || (activeColor === 'b' && isWhite(piece))){
    return;
  }

  performMove(from.r, from.c, toR, toC, { animate: false });
}

async function fetchRandomPuzzle(options = {}){
  if (puzzleLoading) return false;
  const { useBoardLoader = true } = options;
  if (getRandomPuzzleCooldownRemaining() > 0){
    showRandomPuzzleCooldown();
    return false;
  }
  const quota = getQuotaInfo();
  // Older versions could charge for a position that never loaded. A missing
  // active puzzle can reuse that unfinished slot without another charge.
  const recovering = !puzzleData && !quota.state.dayDone && quota.state.started > quota.state.solved;
  if (quota.bonusAvailable){
    updatePuzzleFeedback('info', 'Нажмите «+2 бонусные задачи», чтобы продолжить.');
    updatePuzzleStatus();
    return false;
  }
  if (quota.blocked && !recovering){
    updatePuzzleFeedback('info', `Новая задача будет доступна в 07:00 Мск через ${formatDuration(quota.remainingMs)}.`);
    updatePuzzleStatus();
    return false;
  }

  const previous = buildCurrentPuzzleState();
  const loaderReason = useBoardLoader ? 'puzzle-load' : null;
  const blockedKeys = new Set(loadRecentRandomPuzzleKeys());
  getPuzzleIdentityKeys(previous?.puzzleData).forEach(key => blockedKeys.add(key));
  const stored = getStoredPuzzleState();
  getPuzzleIdentityKeys(stored?.puzzleData).forEach(key => blockedKeys.add(key));
  const assignedPuzzle = quota.unlimited ? null : getAssignedPuzzleForCurrentQuota({skipCurrent:true, excludedKeys:blockedKeys});
  puzzleLoading = true;
  let positionChanged = false;
  try {
    updatePuzzleStatus();
    updatePuzzleFeedback('info', 'Загружаем новую задачу...');
    if (loaderReason) showBoardLoader(loaderReason);
    let prepared = null;
    if (assignedPuzzle && !isDuplicatePuzzle(assignedPuzzle, blockedKeys)){
      try { prepared = preparePuzzle(assignedPuzzle); } catch (error){ console.warn('Assigned puzzle is invalid', error); }
    }
    if (!prepared) prepared = await fetchChessComRandomPuzzleAvoidingDuplicate(blockedKeys, quota.unlimited ? 12 : 7);
    const {data, solution} = prepared;
    if (isDuplicatePuzzle(data, blockedKeys)) throw new Error('Получена повторная задача.');
    const currentQuota = getQuotaInfo();
    const reuseSlot = recovering && currentQuota.state.windowStart === quota.state.windowStart && currentQuota.state.started > currentQuota.state.solved;
    if (currentQuota.blocked && !reuseSlot) throw new Error('Лимит задач исчерпан.');

    positionChanged = true;
    updatePuzzleInfoDisplay(data, solution);
    puzzleLoadedAt = Date.now();
    initialPieceRevealPending = true;
    if (!loadPositionFromFen(data.fen, {persist:false})) throw new Error('Не удалось отобразить позицию.');
    const expectedPieces = boardState.flat().filter(Boolean).length;
    if (!expectedPieces || boardEl.querySelectorAll('.piece').length !== expectedPieces){
      throw new Error('Фигуры не отобразились.');
    }
    if (!reuseSlot && !recordPuzzleStart()) throw new Error('Лимит задач исчерпан.');
    getPuzzleIdentityKeys(data).forEach(rememberRandomPuzzleKey);
    persistMoveHistory();
    persistPuzzleState();
    trackMiniAppEvent('puzzle_started', {
      title: data.title || '', url: data.url || '', publish_time: data.publish_time || null
    });
    // Saving analytics is independent from whether the puzzle was displayed.
    saveCloudStateNow().catch(error => console.warn('Puzzle state sync failed', error));
    return true;
  } catch (error){
    console.warn('Puzzle load error', error);
    if (positionChanged){
      if (!previous || !restorePuzzleState(previous, {persist:false})){
        updatePuzzleInfoDisplay(null);
        puzzleMode = false;
        puzzleLoadedAt = 0;
        loadPositionFromFen(START_FEN, {persist:false});
      }
    }
    updatePuzzleFeedback('error', `${error.message || 'Не удалось загрузить задачу.'} Попытка не списана. Попробуйте снова.`);
    return false;
  } finally {
    puzzleLoading = false;
    updatePuzzleStatus();
    if (loaderReason) hideBoardLoader(loaderReason);
  }
}

function openAnalysisPage(){
  const fen = boardToFen(boardState);
  const version = window.CHESS_MINIAPP_VERSION || '20260514-1';
  const orientation = flipped ? 'black' : 'white';
  const url = `analysis.html?v=${encodeURIComponent(version)}&fen=${encodeURIComponent(fen)}&orientation=${encodeURIComponent(orientation)}`;
  trackMiniAppEvent('analysis_opened', { fen, orientation }, { beacon: true });
  persistPuzzleState();
  window.location.href = url;
}

function closeAnalysisOverlay(){
  if (analysisOverlayEl){
    analysisOverlayEl.classList.remove('active');
  }
  document.body.classList.remove('no-scroll');
}

function refreshEmbeddedSettings(){
  try{
    settingsPageFrameEl?.contentWindow?.postMessage({ type: 'chess-miniapp-refresh-settings' }, '*');
  } catch (err){
    console.warn('Не удалось обновить предзагруженные настройки', err);
  }
}

function openSettingsPage(){
  persistPuzzleState();
  if (!settingsPageOverlayEl || !settingsPageFrameEl){
    const version = window.CHESS_MINIAPP_VERSION || '20260514-1';
    window.location.href = `settings.html?v=${encodeURIComponent(version)}`;
    return;
  }
  refreshEmbeddedSettings();
  settingsPageOverlayEl.classList.add('active');
  settingsPageOverlayEl.setAttribute('aria-hidden', 'false');
  document.body.classList.add('no-scroll');
  settingsPageFrameEl.contentWindow?.focus();
}

function closeSettingsPage(){
  if (!settingsPageOverlayEl) return;
  settingsPageOverlayEl.classList.remove('active');
  settingsPageOverlayEl.setAttribute('aria-hidden', 'true');
  document.body.classList.remove('no-scroll');
}

function restorePuzzleState(saved, options = {}){
  const {suppressRender = false, persist = true} = options;
  if (!isValidStoredPuzzleState(saved)) return false;
  try {
    const savedMoves = saved.puzzleSolutionMoves;
    const prepared = Array.isArray(savedMoves) && savedMoves.length && savedMoves.every(move => typeof move === 'string' && parseMoveKey(move))
      ? {solution:{moves:savedMoves, finalFen:saved.puzzleSolutionTargetFen || null, error:null}}
      : preparePuzzle(saved.puzzleData);
    const parsed = parseFenState(saved.boardFen);
    updatePuzzleInfoDisplay(saved.puzzleData, prepared.solution);
    boardState = parsed.board;
    activeColor = parsed.active;
    castlingRights = parsed.castling;
    enPassantTarget = parsed.enPassant;
    historyStartFen = saved.historyStartFen || saved.boardFen;
    moveHistory = Array.isArray(saved.moveHistory) ? saved.moveHistory : [];
    puzzleMoveIndex = Number.isInteger(saved.puzzleMoveIndex) ? Math.min(saved.puzzleMoveIndex, puzzleSolutionMoves.length) : 0;
    puzzleSolved = !!saved.puzzleSolved;
    puzzleMode = true;
    puzzleStartFen = saved.puzzleStartFen || saved.puzzleData.fen;
    puzzlePlayerColor = saved.puzzlePlayerColor || parseFenState(puzzleStartFen).active;
    updateBoardOrientationForPlayer();
    puzzleSolutionTargetFen = saved.puzzleSolutionTargetFen || prepared.solution.finalFen;
    puzzleLoadedAt = Number(saved.puzzleLoadedAt) || 0;
    puzzleLockedAfterError = !!saved.puzzleLockedAfterError;
    puzzleErrorCount = Number.isInteger(saved.puzzleErrorCount) ? saved.puzzleErrorCount : 0;
    weeklyPuzzleSet = normalizeWeeklyPuzzleSet(saved.weeklyPuzzleSet);
    promotionState = null;
    resetSelection();
    closePromotionDialog();
    closePuzzleOverlay();
    // Always verify that the position can actually be rendered before saving it.
    if (!render()) throw new Error('Не удалось отобразить сохранённую задачу.');
    if (!suppressRender) ensureSolvedFeedbackVisible();
    if (persist){
      persistMoveHistory();
      persistPuzzleState();
    }
    return true;
  } catch (error){
    console.warn('Не удалось восстановить задачу', error);
    if (puzzleData === saved.puzzleData){
      updatePuzzleInfoDisplay(null);
      puzzleMode = false;
      puzzleLoadedAt = 0;
      loadPositionFromFen(START_FEN, {persist:false});
    }
    return false;
  }
}

function hydratePuzzleState(options = {}){
  if (puzzleLoading) return false;
  const loaderReason = options.useBoardLoader ? 'puzzle-hydrate' : null;
  if (loaderReason) showBoardLoader(loaderReason);
  try {
    return restorePuzzleState(getStoredPuzzleState(), options);
  } finally {
    if (loaderReason) hideBoardLoader(loaderReason);
  }
}

if (puzzleBtn){
  puzzleBtn.addEventListener('click', () => {
    fetchRandomPuzzle();
  });
}

if (analyzeBtn){
  analyzeBtn.addEventListener('click', openAnalysisPage);
}

if (resetTimerBtn){
  resetTimerBtn.addEventListener('click', () => {
    resetPuzzleQuota();
  });
}

if (bonusTasksBtn){
  bonusTasksBtn.addEventListener('click', () => {
    requestBonusTasks();
  });
}

if (doneForTodayBtn){
  doneForTodayBtn.addEventListener('click', () => {
    finishForToday();
  });
}

if (openSettingsPageBtn){
  openSettingsPageBtn.addEventListener('click', () => {
    openSettingsPage();
  });
}

if (closeAnalysisBtn){
  closeAnalysisBtn.addEventListener('click', closeAnalysisOverlay);
}

if (analysisOverlayEl){
  analysisOverlayEl.addEventListener('click', (event) => {
    if (event.target === analysisOverlayEl){
      closeAnalysisOverlay();
    }
  });
  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape' && analysisOverlayEl.classList.contains('active')){
      closeAnalysisOverlay();
    }
  });
}

if (settingsDetailsEl){
  const handleOutsideSettingsClick = (event) => {
    if (!settingsDetailsEl.open) return;
    if (settingsDetailsEl.contains(event.target)) return;
    settingsDetailsEl.removeAttribute('open');
  };

  // Use capture phase to react even if inner elements stop propagation (e.g., chess pieces).
  document.addEventListener('pointerdown', handleOutsideSettingsClick, true);

  if (boardTitleEl){
    boardTitleEl.addEventListener('click', () => {
      if (!settingsDetailsEl.open) return;
      settingsDetailsEl.removeAttribute('open');
    });
  }
}

window.addEventListener('message', (event) => {
  if (event.source !== settingsPageFrameEl?.contentWindow) return;
  if (event.data?.type === 'chess-miniapp-close-settings'){
    closeSettingsPage();
  }
  if (event.data?.type === 'chess-miniapp-palette-changed'){
    const paletteName = boardPalettes[event.data.palette] ? event.data.palette : 'default';
    localStorage.setItem(PALETTE_STORAGE_KEY, paletteName);
    applyBoardPalette(paletteName);
    render();
    scheduleCloudStateSave();
  }
  if (event.data?.type === 'chess-miniapp-sound-changed'){
    saveSoundPreference(!!event.data.soundEnabled);
  }
  if (event.data?.type === 'chess-miniapp-piece-set-changed'){
    savePieceSetPreference(event.data.pieceSet);
  }
  if (event.data?.type === 'chess-miniapp-access-updated'){
    adminAccessStateCache = null;
    updatePuzzleStatus();
  }
});

document.addEventListener('keydown', (event) => {
  if (event.key === 'Escape' && settingsPageOverlayEl?.classList.contains('active')){
    closeSettingsPage();
  }
});

window.addEventListener('storage', (event) => {
  if (event.key === SOUND_STORAGE_KEY){
    soundEnabled = loadSoundPreference();
    scheduleCloudStateSave();
  }
  if (event.key === PALETTE_STORAGE_KEY){
    applyBoardPalette(loadPalettePreference());
    render();
  }
  if (event.key === PIECE_SET_STORAGE_KEY){
    applyPieceSet(loadPieceSetPreference());
  }
  if (event.key === getPuzzleStorageKey() || event.key === getQuotaStorageKey() || event.key === getHistoryStorageKey()){
    quotaStateCache = null;
    hydratePuzzleState({ suppressRender: false });
    updatePuzzleStatus();
  }
  if (event.key === getAdminAccessStorageKey()){
    adminAccessStateCache = null;
    updatePuzzleStatus();
  }
});

window.addEventListener('pagehide', endMiniAppSession);
window.addEventListener('beforeunload', endMiniAppSession);

promotionButtons.forEach(btn => {
  btn.addEventListener('click', () => handlePromotionChoice(btn.dataset.piece));
});

applyBoardPalette(loadPalettePreference());
preventZoom();
initTelegram();
setupAudioUnlock();
migrateLegacyLocalState();

async function bootstrapApp(){
  showBoardLoader('assets');
  showBoardLoader('puzzle-init');
  try{
    render();
    await preloadSprites();
    hideBoardLoader('assets');

    const hasTelegramProfile = Boolean(getTelegramInitData());
    const openData = await waitForPromise(analyticsOpenPromise, hasTelegramProfile ? 6000 : 1800);
    const cloudPuzzle = getCloudPuzzleFromState(openData?.app_state);
    const hasCloudPuzzle = isValidStoredPuzzleState(cloudPuzzle);

    if (hasTelegramProfile && openData){
      if (hasCloudPuzzle && isPuzzleStateFreshForCurrentDay(cloudPuzzle)){
        const restoredCloudPuzzle = hydratePuzzleState({ suppressRender: true, useBoardLoader: true });
        if (restoredCloudPuzzle){
          render();
          updatePuzzleStatus();
          ensureSolvedFeedbackVisible();
          return;
        }
      }
    }

    const storedPuzzle = getStoredPuzzleState();
    const restoredPuzzle = storedPuzzle && isPuzzleStateFreshForCurrentDay(storedPuzzle)
      ? hydratePuzzleState({ suppressRender: true, useBoardLoader: true })
      : false;
    if (restoredPuzzle){
      render();
      updatePuzzleStatus();
      ensureSolvedFeedbackVisible();
      return;
    }

    if (puzzleData){
      updatePuzzleInfoDisplay(null);
      puzzleMode = false;
      puzzleLoadedAt = 0;
    }

    await fetchRandomPuzzle({ useBoardLoader: true });
  } catch (err) {
    console.warn('App bootstrap failed', err);
    render();
    updatePuzzleStatus();
  } finally {
    appBootstrapComplete = true;
    hideBoardLoader('assets');
    hideBoardLoader('puzzle-init');
  }
}

bootstrapApp();
