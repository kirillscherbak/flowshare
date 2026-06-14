import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
// https://vitejs.dev/config/
export default defineConfig(function (_a) {
    var mode = _a.mode;
    var isDebug = mode !== 'production';
    return {
        plugins: [react()],
        // Tauri expects the dev server on a fixed port and disables Vite's HMR
        // overlay (Tauri has its own error UI).
        clearScreen: false,
        server: {
            port: 1420,
            strictPort: true,
            host: '127.0.0.1',
            hmr: {
                protocol: 'ws',
                host: '127.0.0.1',
                port: 1421,
            },
            watch: {
                // Ignore the Rust target directory to avoid spurious reloads.
                ignored: ['**/src-tauri/**', '**/tauri/target/**', '**/target/**'],
            },
        },
        envPrefix: ['VITE_', 'TAURI_'],
        build: {
            target: ['es2021', 'chrome105', 'safari15'],
            minify: !isDebug,
            sourcemap: isDebug,
        },
    };
});
