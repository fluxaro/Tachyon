import { defineConfig } from "vite";

const apiTarget = process.env.TACHYON_API_URL ?? "http://localhost:8080";

export default defineConfig({
  base: "./",
  server: {
    proxy: {
      "/admin/api": apiTarget,
      "/v1": apiTarget
    }
  },
  build: {
    outDir: "dist",
    emptyOutDir: false,
    sourcemap: false
  }
});
