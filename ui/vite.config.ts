import { defineConfig } from "vite";

// Vite turns TSX into JavaScript itself, following tsconfig.json's "jsx".
export default defineConfig({
  build: { outDir: "../src/depot/interface", emptyOutDir: true },
});
