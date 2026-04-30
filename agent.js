// =====================================================================
//  RestaurantOS - Agente Local de Impresion
//  Conecta al backend por Socket.IO y enruta tickets a impresoras de red
//  Incluye auto-actualizacion via GitHub Releases + comando socket remoto
// =====================================================================

const { io } = require("socket.io-client");
const net = require("net");
const fs = require("fs");
const path = require("path");
const https = require("https");
const { spawn, execFile } = require("child_process");

// =====================================================================
//  CONFIGURACION
// =====================================================================
const VERSION = "1.0.0"; // <-- IMPORTANTE: incrementar en cada release
const URL_BACKEND = "https://restaurantos-s29v.onrender.com";
const IP_COCINA = "192.168.1.200";
const IP_BARRA = "192.168.1.201";
const PUERTO_IMPRESORA = 9100;
const TOKEN_AGENTE = "La_Langosta";

// GitHub - donde se publican los releases
const GITHUB_OWNER = "AsahioO"; // <-- CAMBIAR
const GITHUB_REPO = "restaurantos-agent";
const ASSET_NAME = "restaurantos-agent.exe"; // nombre del .exe en el release

// Intervalo de chequeo automatico de actualizaciones
const UPDATE_CHECK_INTERVAL_MS = 6 * 60 * 60 * 1000; // 6 horas
const UPDATE_CHECK_INITIAL_DELAY_MS = 30 * 1000; // 30 seg despues de iniciar

// Dedupe de tickets (anti-duplicado del lado del agente)
const VENTANA_DEDUPE_MS = 30 * 1000;

// =====================================================================
//  BANNER
// =====================================================================
console.log("=========================================");
console.log("  RestaurantOS - Agente Local v" + VERSION);
console.log("=========================================");
console.log("  Backend: " + URL_BACKEND);
console.log("  Cocina:  " + IP_COCINA);
console.log("  Barra:   " + IP_BARRA);
console.log("=========================================\n");

// =====================================================================
//  ANTI-DUPLICADOS (defensa adicional contra impresion multiple)
// =====================================================================
const ticketsRecientes = new Map();

function hashBuffer(buf) {
  const data = Buffer.isBuffer(buf) ? buf : Buffer.from(buf);
  let h = 0;
  for (let i = 0; i < data.length; i++) {
    h = ((h << 5) - h + data[i]) | 0;
  }
  return h.toString();
}

function esDuplicado(buffer) {
  const hash = hashBuffer(buffer);
  const ahora = Date.now();
  for (const [k, t] of ticketsRecientes) {
    if (ahora - t > VENTANA_DEDUPE_MS) ticketsRecientes.delete(k);
  }
  if (ticketsRecientes.has(hash)) return true;
  ticketsRecientes.set(hash, ahora);
  return false;
}

// =====================================================================
//  COLA SECUENCIAL DE IMPRESION
// =====================================================================
const colaImpresion = [];
let procesandoCola = false;

async function procesarCola() {
  if (procesandoCola) return;
  procesandoCola = true;
  while (colaImpresion.length > 0) {
    const { ip, buffer } = colaImpresion.shift();
    await imprimirEnRedAsync(ip, buffer);
    await new Promise((r) => setTimeout(r, 1500));
  }
  procesandoCola = false;
}

function imprimirEnRedAsync(ipDestino, bufferData) {
  return new Promise((resolve) => {
    const client = new net.Socket();
    let resolved = false;
    const finish = () => {
      if (!resolved) {
        resolved = true;
        resolve();
      }
    };

    client.setTimeout(5000);

    client.connect(PUERTO_IMPRESORA, ipDestino, () => {
      console.log("[OK] Conectado a impresora " + ipDestino);
      client.write(Buffer.from(bufferData));
      setTimeout(() => {
        client.destroy();
        console.log("[OK] Ticket enviado a " + ipDestino + "\n");
        finish();
      }, 2000);
    });

    client.on("timeout", () => {
      console.log("[TIMEOUT] Impresora " + ipDestino + " no respondio");
      client.destroy();
      finish();
    });

    client.on("error", (err) => {
      console.log("[ERROR] " + ipDestino + ": " + err.message);
      client.destroy();
      finish();
    });
  });
}

function encolarImpresion(ip, buffer) {
  colaImpresion.push({ ip, buffer });
  procesarCola();
}

// =====================================================================
//  AUTO-ACTUALIZACION
// =====================================================================

/**
 * Compara dos versiones semanticas tipo "1.2.3"
 * @returns {number} -1 si a<b, 0 si a==b, 1 si a>b
 */
function compararVersiones(a, b) {
  const pa = a.replace(/^v/, "").split(".").map(Number);
  const pb = b.replace(/^v/, "").split(".").map(Number);
  for (let i = 0; i < 3; i++) {
    const x = pa[i] || 0;
    const y = pb[i] || 0;
    if (x < y) return -1;
    if (x > y) return 1;
  }
  return 0;
}

/**
 * Hace una peticion HTTPS GET y devuelve el body como string.
 * Sigue redirects hasta 5 niveles.
 */
function httpsGet(url, opts = {}, redirects = 5) {
  return new Promise((resolve, reject) => {
    const req = https.get(url, opts, (res) => {
      if (
        res.statusCode >= 300 &&
        res.statusCode < 400 &&
        res.headers.location &&
        redirects > 0
      ) {
        res.resume();
        return resolve(httpsGet(res.headers.location, opts, redirects - 1));
      }
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error("HTTP " + res.statusCode + " - " + url));
      }
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    });
    req.on("error", reject);
    req.setTimeout(15000, () => {
      req.destroy(new Error("Timeout"));
    });
  });
}

/**
 * Descarga un archivo binario a una ruta local con seguimiento de redirects.
 */
function descargarBinario(url, destino, redirects = 5) {
  return new Promise((resolve, reject) => {
    const opts = {
      headers: { "User-Agent": "RestaurantOS-Agent/" + VERSION },
    };
    const req = https.get(url, opts, (res) => {
      if (
        res.statusCode >= 300 &&
        res.statusCode < 400 &&
        res.headers.location &&
        redirects > 0
      ) {
        res.resume();
        return resolve(descargarBinario(res.headers.location, destino, redirects - 1));
      }
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error("HTTP " + res.statusCode));
      }
      const file = fs.createWriteStream(destino);
      res.pipe(file);
      file.on("finish", () => file.close(() => resolve(destino)));
      file.on("error", reject);
    });
    req.on("error", reject);
    req.setTimeout(120000, () => req.destroy(new Error("Timeout descargando")));
  });
}

/**
 * Consulta el ultimo release publico en GitHub.
 * @returns {Promise<{version:string, downloadUrl:string} | null>}
 */
async function consultarUltimoRelease() {
  try {
    const url =
      "https://api.github.com/repos/" + GITHUB_OWNER + "/" + GITHUB_REPO + "/releases/latest";
    const body = await httpsGet(url, {
      headers: {
        "User-Agent": "RestaurantOS-Agent/" + VERSION,
        Accept: "application/vnd.github+json",
      },
    });
    const data = JSON.parse(body);
    const version = (data.tag_name || "").replace(/^v/, "");
    if (!version) return null;
    const asset = (data.assets || []).find((a) => a.name === ASSET_NAME);
    if (!asset) {
      console.log("[UPDATE] Release " + version + " no contiene " + ASSET_NAME);
      return null;
    }
    return { version, downloadUrl: asset.browser_download_url };
  } catch (err) {
    console.log("[UPDATE] Error consultando releases: " + err.message);
    return null;
  }
}

let actualizandose = false;

/**
 * Verifica y aplica actualizacion si hay una nueva version disponible.
 */
async function verificarYActualizar(forzado = false) {
  if (actualizandose) return;

  console.log(
    "[UPDATE] Verificando actualizaciones... " + (forzado ? "(forzado)" : "(automatico)")
  );

  const release = await consultarUltimoRelease();
  if (!release) {
    console.log("[UPDATE] No se pudo obtener informacion de releases");
    return;
  }

  const cmp = compararVersiones(VERSION, release.version);
  if (cmp >= 0) {
    console.log(
      "[UPDATE] Version actual (" + VERSION + ") esta al dia. Ultima: " + release.version
    );
    return;
  }

  console.log("[UPDATE] Nueva version disponible: " + release.version + " (actual: " + VERSION + ")");
  actualizandose = true;

  try {
    await aplicarActualizacion(release);
  } catch (err) {
    console.log("[UPDATE] Fallo la actualizacion: " + err.message);
    actualizandose = false;
  }
}

/**
 * Descarga el nuevo .exe y lanza el script updater que reemplaza el actual.
 */
async function aplicarActualizacion(release) {
  // Solo tiene sentido cuando corre como .exe empacado con pkg
  if (!process.pkg) {
    console.log("[UPDATE] Modo desarrollo (no empacado). Skip de auto-update.");
    return;
  }

  const exeActual = process.execPath; // ej: C:\RestaurantOS\restaurantos-agent.exe
  const carpeta = path.dirname(exeActual);
  const exeNuevo = path.join(carpeta, "restaurantos-agent.new.exe");
  const exeBackup = path.join(carpeta, "restaurantos-agent.old.exe");
  const updaterBat = path.join(carpeta, "updater.bat");

  console.log("[UPDATE] Descargando " + release.downloadUrl);
  await descargarBinario(release.downloadUrl, exeNuevo);
  console.log("[UPDATE] Descarga completa: " + exeNuevo);

  // Crear el .bat updater (no se puede sobrescribir el .exe que esta corriendo
  // en Windows, asi que un .bat externo lo hace despues de que cerremos)
  const batContent = [
    "@echo off",
    "rem RestaurantOS Updater - generado automaticamente",
    "rem Espera a que el agente actual cierre, reemplaza el .exe y lo reinicia",
    "echo.",
    "echo ============================================",
    "echo   Actualizando RestaurantOS Agent...",
    "echo ============================================",
    "timeout /t 3 /nobreak >nul",
    'if exist "' + exeBackup + '" del /q "' + exeBackup + '"',
    'rename "' + exeActual + '" "' + path.basename(exeBackup) + '"',
    'rename "' + exeNuevo + '" "' + path.basename(exeActual) + '"',
    "echo Reiniciando agente...",
    "timeout /t 1 /nobreak >nul",
    'start "" "' + exeActual + '"',
    'del /q "' + exeBackup + '" 2>nul',
    'del /q "%~f0"',
    "exit",
  ].join("\r\n");

  fs.writeFileSync(updaterBat, batContent, "utf8");
  console.log("[UPDATE] Updater script creado: " + updaterBat);

  // Lanzar el .bat de forma desacoplada y salir
  console.log("[UPDATE] Lanzando updater y cerrando agente actual...");
  const child = spawn("cmd.exe", ["/c", updaterBat], {
    detached: true,
    stdio: "ignore",
    windowsHide: false,
  });
  child.unref();

  // Dar tiempo a que el .bat arranque antes de morir
  setTimeout(() => {
    console.log("[UPDATE] Saliendo. El nuevo agente arrancara en unos segundos.");
    process.exit(0);
  }, 1500);
}

// =====================================================================
//  CONEXION SOCKET.IO
// =====================================================================
const socket = io(URL_BACKEND, {
  auth: { token: TOKEN_AGENTE },
  transports: ["websocket", "polling"],
  reconnection: true,
  reconnectionAttempts: Infinity,
  reconnectionDelay: 2000,
  reconnectionDelayMax: 10000,
  forceNew: false,
});

// Handlers como funciones nombradas para poder removerlos con .off()
function handlerCocina(data) {
  if (esDuplicado(data)) {
    console.log("[DEDUPE] Ticket COCINA duplicado ignorado");
    return;
  }
  console.log("=========================================");
  console.log("  NUEVA ORDEN COCINA -> " + IP_COCINA);
  console.log("=========================================");
  encolarImpresion(IP_COCINA, data);
}

function handlerBarra(data) {
  if (esDuplicado(data)) {
    console.log("[DEDUPE] Ticket BARRA duplicado ignorado");
    return;
  }
  console.log("=========================================");
  console.log("  NUEVA ORDEN BARRA -> " + IP_BARRA);
  console.log("=========================================");
  encolarImpresion(IP_BARRA, data);
}

function handlerUpdate(payload) {
  console.log("[UPDATE] Comando remoto recibido del backend");
  if (payload && payload.version) {
    console.log("[UPDATE] Version solicitada: " + payload.version);
  }
  verificarYActualizar(true);
}

// CRITICO: .off antes de .on para que NUNCA se acumulen listeners
socket.off("imprimir_cocina", handlerCocina);
socket.on("imprimir_cocina", handlerCocina);

socket.off("imprimir_barra", handlerBarra);
socket.on("imprimir_barra", handlerBarra);

socket.off("agent:update", handlerUpdate);
socket.on("agent:update", handlerUpdate);

socket.on("connect", () => {
  console.log("[SOCKET] Conectado (id: " + socket.id + ")");
  console.log("[SOCKET] Escuchando ordenes...\n");
  // Anunciar version al backend (opcional, util para diagnostico)
  socket.emit("agent:hello", { version: VERSION });
});

socket.on("connect_error", (err) => {
  console.log("[SOCKET] Error de conexion: " + err.message);
});

socket.on("disconnect", (reason) => {
  console.log("[SOCKET] Desconectado: " + reason);
});

// =====================================================================
//  TIMERS DE AUTO-UPDATE
// =====================================================================
setTimeout(() => verificarYActualizar(false), UPDATE_CHECK_INITIAL_DELAY_MS);
setInterval(() => verificarYActualizar(false), UPDATE_CHECK_INTERVAL_MS);

// =====================================================================
//  PROTECCION ANTI-CIERRE
// =====================================================================
process.on("uncaughtException", (err) => {
  console.error("[FATAL] Excepcion no atrapada:", err);
});

process.on("unhandledRejection", (err) => {
  console.error("[FATAL] Promise rechazada:", err);
});

process.stdin.resume();
console.log("[OK] Sistema activo. Ctrl+C para salir.\n");
