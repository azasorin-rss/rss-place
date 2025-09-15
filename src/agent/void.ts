import { oklab, rgb } from 'culori';
import { getTerminalSize } from '../draw';
import { argv } from '../index';
import { createLogger } from '../log';
import { createConsumer } from '../read';
import type { PlaceMessage } from '../schema';
import { coordsToKey, keyToCoords, type MapState } from '../state';
import { PixelWriter } from '../write';

export const logger = createLogger({
  console: true,
});

// Duration constants (in milliseconds)
const MESSAGE_LOADING_TIMEOUT = 2000;
const MESSAGE_LOADING_CHECK_INTERVAL = 500;
const VOID_SPREAD_COOLDOWN = 1000;
const COOLDOWN_CHECK_INTERVAL = 100;

// Void spread behavior constants
const LUMINANCE_DECAY_FACTOR = -5;
const DISTANCE_DECAY_FACTOR = -3;

function distanceToClosestVoidTile(
  x: number,
  y: number,
  voidTiles: Set<string>,
): number {
  let minDistance = 1000;
  for (const tileCoords of voidTiles) {
    const { row, col } = keyToCoords(tileCoords);
    const distance = Math.hypot(x - row, y - col);
    if (distance < minDistance) {
      minDistance = distance;
    }
  }
  return minDistance;
}

function getTileLuminance(
  tile: { color: { r: number; g: number; b: number } } | undefined,
): number {
  const r = (tile?.color.r ?? 0) / 255;
  const g = (tile?.color.g ?? 0) / 255;
  const b = (tile?.color.b ?? 0) / 255;

  const rgbColor = rgb({ mode: 'rgb', r, g, b });
  const oklabColor = oklab(rgbColor);

  // Need to set a ceiling because the value returned is sometimes slightly
  // above 1 (due to floating point precision error I think?)
  return Math.min(oklabColor.l, 1);
}

function pickRandomTile(
  xSize: number,
  ySize: number,
  state: MapState,
): {
  coords: { x: number; y: number };
  key: string;
  tile: { color: { r: number; g: number; b: number } } | undefined;
} {
  const x = Math.round(Math.random() * xSize);
  const y = Math.round(Math.random() * ySize);
  const coords = { x, y };
  const key = coordsToKey(x, y);
  const tile = state.get(key);

  return { coords, key, tile };
}

function calculateVoidSpreadProbability(
  luminance: number,
  distance: number,
): number {
  // Calculate luminance decay: darker tiles are more likely to be consumed
  const luminanceFactor = Math.exp(LUMINANCE_DECAY_FACTOR * luminance);

  // Calculate distance decay: tiles closer to void are more likely to be consumed
  const distanceFactor = Math.exp(DISTANCE_DECAY_FACTOR * distance);

  // Calculate geometric mean
  const probability = Math.sqrt(luminanceFactor * distanceFactor);

  return probability;
}

async function spread() {
  const username = argv.username;

  const { rows, cols } = getTerminalSize();
  const xSize = rows * 2;
  const ySize = cols;

  const voidTiles = new Set<string>();

  let messageCount = 0;
  let lastMessageTime = Date.now();

  const updateLocalState = (message: PlaceMessage) => {
    messageCount++;
    lastMessageTime = Date.now();

    const key = coordsToKey(message.loc.row, message.loc.col);

    if (
      message.color.r === 60 &&
      message.color.g === 0 &&
      message.color.b === 132
    ) {
      voidTiles.add(key);
    } else if (voidTiles.has(key)) {
      voidTiles.delete(key);
    }
  };

  const { state, consumer } = await createConsumer(
    username,
    updateLocalState,
    logger.error.bind(logger),
    logger.log.bind(logger),
    argv.reset,
    logger,
  );

  const pixelWriter = new PixelWriter(logger);

  const shutdown = async () => {
    logger.log('Received SIGTERM, shutting down...');
    running = false;

    try {
      await consumer.disconnect();
      await pixelWriter.disconnect();
      logger.log('Consumer disconnected');
      process.exit(0);
    } catch (error) {
      logger.error(`Error during shutdown: ${error}`);
      process.exit(1);
    }
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  // Wait for message loading to complete
  await new Promise<void>((resolve) => {
    const checkInterval = setInterval(() => {
      if (Date.now() - lastMessageTime > MESSAGE_LOADING_TIMEOUT) {
        logger.log(
          `Loaded ${messageCount} messages, starting void spreading...`,
        );
        clearInterval(checkInterval);
        resolve();
      }
    }, MESSAGE_LOADING_CHECK_INTERVAL);
  });

  pixelWriter.connect();

  let startTime = Date.now();
  let running = true;
  while (running) {
    const { coords, key, tile } = pickRandomTile(xSize, ySize, state);

    if (voidTiles.has(key)) {
      continue;
    }

    const distance = distanceToClosestVoidTile(coords.x, coords.y, voidTiles);
    if (distance > 3) {
      continue;
    }
    const luminance = getTileLuminance(tile);
    const probability = calculateVoidSpreadProbability(luminance, distance);

    // TODO: INCORPORATE DISTANCE FROM MOST RECENTLY PLACED VOID TILE AND DIRECTION
    // TODO: Discover contiguous void "masses" and use the mass to determine growth factor/speed
    // This opens up the possibility of killing a void spawn point by overpowering it

    if (Math.random() < probability) {
      while (Date.now() - startTime < VOID_SPREAD_COOLDOWN) {
        await new Promise((resolve) =>
          setTimeout(resolve, COOLDOWN_CHECK_INTERVAL),
        );
      }

      logger.log(
        `Void spread: (${coords.x},${coords.y}) | distance: ${distance.toFixed(2)} | luminance: ${luminance.toFixed(3)} | probability: ${probability.toFixed(4)}`,
      );

      pixelWriter.drawPixel(username, coords.x, coords.y, {
        r: 60,
        g: 0,
        b: 132,
      });
      startTime = Date.now();
    }
  }

  logger.log('Loop terminated gracefully');
}

spread();
