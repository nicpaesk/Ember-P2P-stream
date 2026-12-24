// Bundle the license texts actually shipped with crates and frontend packages.
// Never include the local paths printed by Cargo for workspace packages.
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const seen = new Set();
function notice(name, license, dir) {
  console.log(`\n${name}  |  ${license || 'See package license'}`);
  if (!dir || !existsSync(dir)) return;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (!entry.isFile() || !/^(?:license|licence|copying|notice)(?:[-._].*)?$/i.test(entry.name)) continue;
    const text = readFileSync(join(dir, entry.name), 'utf8').trim();
    if (seen.has(text)) continue;
    seen.add(text);
    console.log(text);
  }
}

console.log(`Ember and EmberStream are distributed under GPL-3.0-only. See LICENSE.
Source and build instructions: https://github.com/nicpaesk/Ember-P2P-stream
The revision is recorded in BUILD.
IP geolocation by DB-IP (https://db-ip.com), DB-IP Country Lite, CC BY 4.0
https://creativecommons.org/licenses/by/4.0/
The musl libc license follows: https://musl.libc.org/copyright.html`);
console.log(readFileSync(new URL('./musl-COPYRIGHT', import.meta.url), 'utf8'));

const manifest = 'src-tauri/Cargo.toml';
const args = ['--offline', '--locked', '--manifest-path', manifest, '--no-default-features', '--features', 'server'];
const metadata = JSON.parse(execFileSync('cargo', ['metadata', ...args, '--filter-platform', 'x86_64-unknown-linux-musl', '--format-version', '1'], { maxBuffer: 64 * 1024 * 1024 }));
console.log('\nRust dependencies');
for (const p of metadata.packages.filter(p => p.source)) {
  notice(p.name + ' ' + p.version, p.license, join(p.manifest_path, '..'));
}
console.log('\nWeb dependencies');
for (const [path, p] of Object.entries(JSON.parse(readFileSync('package-lock.json')).packages)) {
  if (path && existsSync(path)) notice(path.split('node_modules/').pop() + ' ' + p.version, p.license, path);
}
