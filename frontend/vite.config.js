import { defineConfig } from "vite";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const projectRoot = path.resolve(__dirname, "..");

export default defineConfig({
  root: __dirname,
  server: {
    host: "127.0.0.1",
    port: 5173,
    fs: {
      allow: [projectRoot]
    }
  },
  build: {
    outDir: path.resolve(projectRoot, "dist"),
    emptyOutDir: true
  }
});
