import { createRequire as __nmCreateRequire } from 'node:module';
const require = __nmCreateRequire(import.meta.url);

// scripts/client/launcher.ts
import { spawn, spawnSync } from "node:child_process";
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { get as httpGet } from "node:http";
import { get as httpsGet } from "node:https";
import { connect } from "node:net";
import { networkInterfaces } from "node:os";
import { join, resolve } from "node:path";
var ROOT = process.env.NM_ROOT ? resolve(process.env.NM_ROOT) : resolve(import.meta.dirname, "..");
var WIN = process.platform === "win32";
var CMD = WIN ? "naramotion" : "./naramotion";
var RUN_DIR = join(ROOT, "data", "run");
var LOG_DIR = join(ROOT, "logs");
var SOLARXR_PORT = 21110;
var LABEL = { slimevr: "Server tracking", host: "Server web" };
var sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function die(msg) {
  console.error(`
\u2717 ${msg}
`);
  process.exit(1);
}
function loadConfig() {
  const file = join(ROOT, "config.json");
  const def = { hotspotIp: "auto", httpPort: 8080, httpsPort: 8443, slimevrJar: "slimevr/slimevr.jar" };
  if (!existsSync(file)) return def;
  try {
    return { ...def, ...JSON.parse(readFileSync(file, "utf8")) };
  } catch (e) {
    die(`config.json tidak bisa dibaca (${e.message}).
  Periksa tanda koma/kutip, atau kembalikan dari salinan aslinya.`);
  }
}
function pidFile(p) {
  return join(RUN_DIR, `${p}.pid`);
}
function alive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e.code === "EPERM";
  }
}
function isOurs(p, pid) {
  if (!alive(pid)) return false;
  if (WIN) {
    const r = spawnSync("tasklist", ["/FI", `PID eq ${pid}`, "/FO", "CSV", "/NH"], { encoding: "utf8", windowsHide: true });
    const image = (r.stdout ?? "").toLowerCase();
    return p === "slimevr" ? image.includes("java") : image.includes("node");
  }
  try {
    const cmdline = readFileSync(`/proc/${pid}/cmdline`, "utf8");
    return p === "slimevr" ? cmdline.includes("slimevr") : cmdline.includes("host.mjs");
  } catch {
    return true;
  }
}
function readPid(p) {
  try {
    const pid = Number(readFileSync(pidFile(p), "utf8").trim());
    if (Number.isInteger(pid) && pid > 0 && isOurs(p, pid)) return pid;
  } catch {
  }
  rmSync(pidFile(p), { force: true });
  return null;
}
function portOpen(port, host = "127.0.0.1", timeout = 500) {
  return new Promise((res) => {
    const s = connect({ host, port });
    const done = (ok) => {
      s.destroy();
      res(ok);
    };
    s.setTimeout(timeout, () => done(false));
    s.once("connect", () => done(true));
    s.once("error", () => done(false));
  });
}
function health(cfg) {
  return new Promise((res) => {
    const opts = { host: "127.0.0.1", path: "/health", timeout: 1500 };
    const onRes = (r) => {
      let body = "";
      r.setEncoding("utf8");
      r.on("data", (c) => body += c);
      r.on("end", () => {
        try {
          res(JSON.parse(body));
        } catch {
          res(null);
        }
      });
    };
    const req = cfg.httpPort ? httpGet({ ...opts, port: cfg.httpPort }, onRes) : httpsGet({ ...opts, port: cfg.httpsPort, rejectUnauthorized: false }, onRes);
    req.on("timeout", () => req.destroy());
    req.on("error", () => res(null));
  });
}
function tail(file, n = 15) {
  try {
    return readFileSync(file, "utf8").trimEnd().split(/\r?\n/).slice(-n).map((l) => `    ${l}`).join("\n");
  } catch {
    return "    (log kosong)";
  }
}
function openLog(name) {
  mkdirSync(LOG_DIR, { recursive: true });
  const path = join(LOG_DIR, `${name}.log`);
  try {
    if (statSync(path).size > 5 * 1024 * 1024) renameSync(path, `${path}.1`);
  } catch {
  }
  const fd = openSync(path, "a");
  writeFileSync(fd, `
===== ${(/* @__PURE__ */ new Date()).toISOString()} mulai =====
`);
  return { fd, path };
}
function localIps() {
  const out = [];
  for (const list of Object.values(networkInterfaces())) {
    for (const a of list ?? []) if (a.family === "IPv4" && !a.internal) out.push(a.address);
  }
  return out;
}
function checkNode() {
  const [maj, min] = process.versions.node.split(".").map(Number);
  if (maj < 20 || maj === 20 && min < 11) {
    die(`Node.js ${process.versions.node} terlalu lama. Butuh Node.js 20.11 atau lebih baru (lihat README.md).`);
  }
}
function javaVersion(bin) {
  const r = spawnSync(bin, ["-version"], { encoding: "utf8", windowsHide: true });
  if (r.error || r.status !== 0) return null;
  const m = /version "(\d+)(?:\.(\d+))?/.exec(`${r.stderr}${r.stdout}`);
  if (!m) return null;
  const major = Number(m[1]);
  return major === 1 ? Number(m[2]) : major;
}
function findJava(cfg) {
  const exe = WIN ? "java.exe" : "java";
  const candidates = [
    cfg.java,
    join(ROOT, "runtime", "java", "bin", exe),
    process.env.JAVA_HOME ? join(process.env.JAVA_HOME, "bin", exe) : void 0,
    "java"
  ].filter((c) => !!c && (c === "java" || existsSync(c)));
  let tooOld = null;
  for (const c of candidates) {
    const v = javaVersion(c);
    if (v !== null && v >= 17) return c;
    if (v !== null) tooOld = `${c} (versi ${v})`;
  }
  die(
    (tooOld ? `Java yang ditemukan terlalu lama: ${tooOld}. ` : "Java belum terpasang. ") + "Butuh Java 17 atau lebih baru.\n" + (WIN ? '  Pasang "Eclipse Temurin JRE 17" (atau lebih baru) dari adoptium.net, lalu jalankan ulang.' : "  Ubuntu/Debian: sudo apt install openjdk-17-jre-headless") + '\n  Lihat README.md bagian "Persiapan".'
  );
}
function hotspotOn(cfg) {
  const h = cfg.hotspot ?? {};
  if (WIN) {
    console.log(
      `Di Windows, hotspot dinyalakan manual:
  Settings \u2192 Network & internet \u2192 Mobile hotspot \u2192 On
  Nama jaringan: ${h.ssid ?? "(lihat config.json)"}, band: 2.4 GHz.
  Laptop memakai IP 192.168.137.1 di hotspot ini.`
    );
    return;
  }
  if (!h.ssid || !h.password) die('Isi "hotspot.ssid" dan "hotspot.password" di config.json dulu (harus sama dengan WiFi yang diset di tracker).');
  if (h.password.length < 8) die("Password hotspot minimal 8 karakter.");
  console.log(`Menyalakan hotspot "${h.ssid}" (2.4 GHz)\u2026`);
  const r = spawnSync(
    "nmcli",
    ["device", "wifi", "hotspot", "con-name", "naramotion-hotspot", "ssid", h.ssid, "password", h.password, "band", "bg"],
    { encoding: "utf8" }
  );
  if (r.error) die("Perintah nmcli tidak ditemukan. Nyalakan hotspot lewat pengaturan WiFi, atau pasang NetworkManager.");
  if (r.status !== 0) die(`Hotspot gagal dinyalakan:
${(r.stderr || r.stdout).trim()}`);
  console.log("\u2713 Hotspot menyala (IP laptop biasanya 10.42.0.1).");
}
function hotspotOff() {
  if (WIN) {
    console.log("Di Windows, matikan lewat Settings \u2192 Network & internet \u2192 Mobile hotspot.");
    return;
  }
  const r = spawnSync("nmcli", ["connection", "down", "naramotion-hotspot"], { encoding: "utf8" });
  if (r.status === 0) console.log("\u2713 Hotspot dimatikan.");
  else console.log("Hotspot tidak sedang menyala.");
}
async function startSlimevr(cfg) {
  if (readPid("slimevr")) return console.log(`\u2713 ${LABEL.slimevr} sudah berjalan.`);
  if (await portOpen(SOLARXR_PORT)) {
    console.log(`! Port ${SOLARXR_PORT} sudah dipakai program lain (mungkin aplikasi SlimeVR terbuka). Program itu yang dipakai.`);
    return;
  }
  const java = findJava(cfg);
  const jar = resolve(ROOT, cfg.slimevrJar);
  if (!existsSync(jar)) die(`File server tracking tidak ada: ${jar}`);
  const cwd = resolve(jar, "..");
  mkdirSync(join(cwd, "config"), { recursive: true });
  const log = openLog("server-tracking");
  const args = ["-Djava.awt.headless=true", "-jar", jar, "run", ...WIN ? [] : ["--no-udev"]];
  const child = spawn(java, args, { cwd, detached: true, windowsHide: true, stdio: ["ignore", log.fd, log.fd] });
  closeSync(log.fd);
  if (!child.pid) die(`${LABEL.slimevr} gagal dijalankan. Log: ${log.path}`);
  child.unref();
  mkdirSync(RUN_DIR, { recursive: true });
  writeFileSync(pidFile("slimevr"), String(child.pid));
  process.stdout.write(`  Menyalakan ${LABEL.slimevr.toLowerCase()}`);
  for (let i = 0; i < 120; i++) {
    if (await portOpen(SOLARXR_PORT)) {
      process.stdout.write(" siap\n");
      return;
    }
    if (!alive(child.pid)) break;
    process.stdout.write(i % 4 === 0 ? "." : "");
    await sleep(500);
  }
  process.stdout.write("\n");
  die(`${LABEL.slimevr} tidak menyala. Akhir log (${log.path}):
${tail(log.path)}`);
}
async function startHost(cfg) {
  if (readPid("host")) return console.log(`\u2713 ${LABEL.host} sudah berjalan.`);
  const script = join(ROOT, "app", "host.mjs");
  if (!existsSync(script)) die(`File aplikasi tidak lengkap: ${script}`);
  const log = openLog("server-web");
  const child = spawn(process.execPath, [script], {
    cwd: ROOT,
    detached: true,
    windowsHide: true,
    stdio: ["ignore", log.fd, log.fd],
    env: { ...process.env, NM_ROOT: ROOT, NM_CONFIG: join(ROOT, "config.json") }
  });
  closeSync(log.fd);
  if (!child.pid) die(`${LABEL.host} gagal dijalankan. Log: ${log.path}`);
  child.unref();
  mkdirSync(RUN_DIR, { recursive: true });
  writeFileSync(pidFile("host"), String(child.pid));
  process.stdout.write(`  Menyalakan ${LABEL.host.toLowerCase()}`);
  for (let i = 0; i < 60; i++) {
    if (await health(cfg)) {
      process.stdout.write(" siap\n");
      return;
    }
    if (!alive(child.pid)) break;
    process.stdout.write(i % 4 === 0 ? "." : "");
    await sleep(500);
  }
  process.stdout.write("\n");
  rmSync(pidFile("host"), { force: true });
  die(`${LABEL.host} tidak menyala. Akhir log (${log.path}):
${tail(log.path)}`);
}
async function stopProc(p) {
  const pid = readPid(p);
  if (!pid) return console.log(`  ${LABEL[p]}: tidak berjalan`);
  try {
    process.kill(pid, "SIGTERM");
  } catch {
  }
  for (let i = 0; i < 20 && alive(pid); i++) await sleep(250);
  if (alive(pid)) {
    try {
      process.kill(pid, "SIGKILL");
    } catch {
    }
  }
  rmSync(pidFile(p), { force: true });
  console.log(`  ${LABEL[p]}: dimatikan`);
}
function printUrls(cfg, h) {
  const ip = h?.hotspotIp ?? (cfg.hotspotIp === "auto" ? localIps()[0] ?? "localhost" : cfg.hotspotIp);
  const ips = localIps();
  const lokal = cfg.httpPort ? `http://localhost:${cfg.httpPort}` : `https://localhost:${cfg.httpsPort}`;
  const quest = cfg.httpsPort ? `https://${ip}:${cfg.httpsPort}` : `http://${ip}:${cfg.httpPort}`;
  console.log("\n  Buka alamat berikut:");
  console.log(`    Quest (headset VR)   : ${quest}`);
  console.log(`    Laptop (operator)    : ${lokal}/operator`);
  console.log(`    Proyektor (penonton) : ${lokal}/spectator`);
  if (!ips.includes(ip)) {
    console.log(`
  ! IP ${ip} belum ada di laptop ini: hotspot belum menyala?` + (WIN ? "" : `  \u2192  ${CMD} hotspot`));
  }
  const lain = ips.filter((x) => x !== ip);
  if (lain.length) console.log(`  (Alamat lain laptop ini: ${lain.join(", ")})`);
}
async function cmdStart() {
  checkNode();
  const cfg = loadConfig();
  console.log("Nara Motion \u2014 menyalakan\u2026");
  if (cfg.hotspot?.nyalakanOtomatis && !WIN) {
    if (!localIps().includes("10.42.0.1")) hotspotOn(cfg);
  }
  await startSlimevr(cfg);
  await startHost(cfg);
  const h = await health(cfg);
  console.log("\n\u2713 Nara Motion berjalan.");
  printUrls(cfg, h);
  console.log(`
  Matikan dengan: ${CMD} stop     \xB7  Cek: ${CMD} status
`);
}
async function cmdStop() {
  console.log("Nara Motion \u2014 mematikan\u2026");
  await stopProc("host");
  await stopProc("slimevr");
  console.log("\u2713 Selesai.");
}
async function cmdStatus() {
  const cfg = loadConfig();
  const sPid = readPid("slimevr");
  const hPid = readPid("host");
  const sxOpen = await portOpen(SOLARXR_PORT);
  const h = hPid ? await health(cfg) : null;
  const tanda = (ok) => ok ? "\u2713" : "\u2717";
  console.log("Nara Motion \u2014 status");
  console.log(`  ${tanda(sxOpen)} ${LABEL.slimevr.padEnd(16)}: ${sPid ? `berjalan (PID ${sPid})` : sxOpen ? "berjalan (program lain)" : "mati"}`);
  console.log(`  ${tanda(!!h)} ${LABEL.host.padEnd(16)}: ${hPid ? h ? `berjalan (PID ${hPid})` : `PID ${hPid}, tidak menjawab` : "mati"}`);
  if (h) {
    console.log(`  ${tanda(h.solarxr.reachable)} Data tracking    : ${h.solarxr.reachable ? "tersambung" : "server web tidak bisa menghubungi server tracking"}`);
    printUrls(cfg, h);
  }
  console.log("");
  if (!hPid || !sxOpen) process.exitCode = 1;
}
function runTool(name, args, perintah) {
  checkNode();
  const r = spawnSync(process.execPath, [join(ROOT, "app", "tools", `${name}.mjs`), ...args], {
    stdio: "inherit",
    env: { ...process.env, NM_PERINTAH: perintah }
  });
  process.exitCode = r.status ?? 1;
}
async function needTracking() {
  if (!await portOpen(SOLARXR_PORT)) die(`Server tracking belum berjalan. Jalankan dulu: ${CMD} start`);
}
function cmdLog(args) {
  const which = args[0] === "tracking" ? "server-tracking" : "server-web";
  const n = Number(args[1]) || 40;
  const path = join(LOG_DIR, `${which}.log`);
  console.log(`--- ${path} (${n} baris terakhir) ---`);
  console.log(tail(path, n));
}
function help() {
  console.log(`Nara Motion

Pemakaian: ${CMD} <perintah>

  start              Nyalakan semua (server tracking + server web), lalu tampilkan alamat
  stop               Matikan semua
  restart            stop lalu start
  status             Cek apa saja yang berjalan
  tracker            Daftar tracker yang tersambung
  tracker 1.0=CHEST  Tetapkan bagian tubuh tracker (lihat: ${CMD} tracker --help)
  izinkan [MAC]      Tampilkan / setujui tracker baru yang belum dikenal
  hotspot [off]      Nyalakan / matikan hotspot WiFi (Linux; Windows: petunjuk manual)
  log [tracking] [N] Tampilkan N baris terakhir log server web (atau server tracking)

Panduan lengkap: README.md
`);
}
var [cmd, ...rest] = process.argv.slice(2);
switch (cmd) {
  case "start":
    await cmdStart();
    break;
  case "stop":
    await cmdStop();
    break;
  case "restart":
    await cmdStop();
    await cmdStart();
    break;
  case "status":
    await cmdStatus();
    break;
  case "tracker":
    if (!rest.includes("--help") && !rest.includes("-h")) await needTracking();
    runTool("tracker", rest, `${CMD} tracker`);
    break;
  case "izinkan":
    await needTracking();
    runTool("izinkan", rest, `${CMD} izinkan`);
    break;
  case "hotspot":
    if (rest[0] === "off") hotspotOff();
    else hotspotOn(loadConfig());
    break;
  case "log":
    cmdLog(rest);
    break;
  case void 0:
  case "help":
  case "--help":
  case "-h":
    help();
    break;
  default:
    console.error(`Perintah tidak dikenal: ${cmd}
`);
    help();
    process.exitCode = 2;
}
