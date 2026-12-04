/**
 * WEAVER — Server Environment Loader
 *
 * Loads `.env` and `.env.local` for CLI entrypoints (`server/start.js`,
 * `server/migrate.js`) without overriding variables already provided by the
 * process environment. Keeps `.env.local` (e.g., Neon-pulled variables) higher
 * precedence than `.env`.
 */

import fs from "node:fs";
import path from "node:path";
import { parseEnv } from "node:util";

export function loadServerEnvFiles({ cwd = process.cwd(), env = process.env } = {}) {
  const preExistingKeys = new Set(Object.keys(env));

  for (const filename of [".env", ".env.local"]) {
    const filePath = path.resolve(cwd, filename);
    if (!fs.existsSync(filePath)) {
      continue;
    }
    const raw = fs.readFileSync(filePath, "utf8");
    const parsed = parseEnv(raw);
    for (const [key, value] of Object.entries(parsed)) {
      if (!preExistingKeys.has(key) && value !== undefined) {
        env[key] = value;
      }
    }
  }
}
