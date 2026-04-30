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
const VERSION = "1.2.0"; // <-- IMPORTANTE: incrementar en cada release
const URL_BACKEND = "https://restaurantos-s29v.onrender.com";
const IP_COCINA = "192.168.1.200";
const IP_BARRA = "192.168.1.201";
const PUERTO_IMPRESORA = 9100;
const TOKEN_AGENTE = "La_Langosta";

// GitHub - donde se publican los releases
const GITHUB_OWNER = "AsahioO";
const GITHUB_REPO = "restaurantos-agent";
const ASSET_NAME = "restaurantos-agent.exe"; // nombre del .exe en el release

// Intervalo de chequeo automatico de actualizaciones
const UPDATE_CHECK_INTERVAL_MS = 6 * 60 * 60 * 1000; // 6 horas
const UPDATE_CHECK_INITIAL_DELAY_MS = 30 * 1000; // 30 seg despues de iniciar

// Dedupe de tickets (anti-duplicado del lado del agente)
const VENTANA_DEDUPE_MS = 30 * 1000;

// =====================================================================
//  COLORES ANSI + LOGGER
// =====================================================================
// Habilitar colores ANSI en cmd.exe legacy (Windows)
try {
  if (process.platform === "win32" && process.stdout.isTTY) {
    // En Node 18+ esto suele estar habilitado por defecto, pero por seguridad:
    process.stdout.write("\x1b[?25h"); // mostrar cursor
  }
} catch (_) {}

const C = {
  reset: "\x1b[0m",
  bold: "\x1b[1m",
  dim: "\x1b[2m",
  // Colores de texto
  black: "\x1b[30m",
  red: "\x1b[31m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  blue: "\x1b[34m",
  magenta: "\x1b[35m",
  cyan: "\x1b[36m",
  white: "\x1b[37m",
  gray: "\x1b[90m",
  // Brillantes
  brRed: "\x1b[91m",
  brGreen: "\x1b[92m",
  brYellow: "\x1b[93m",
  brBlue: "\x1b[94m",
  brMagenta: "\x1b[95m",
  brCyan: "\x1b[96m",
  // Fondos
  bgGreen: "\x1b[42m",
  bgRed: "\x1b[41m",
  bgYellow: "\x1b[43m",
  bgBlue: "\x1b[44m",
  bgMagenta: "\x1b[45m",
  bgCyan: "\x1b[46m",
};

function timestamp() {
  const d = new Date();
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${C.gray}[${hh}:${mm}:${ss}]${C.reset}`;
}

function tag(label, color) {
  return `${color}${C.bold}${label}${C.reset}`;
}

const log = {
  info: (msg) => console.log(`${timestamp()} ${tag("ℹ INFO   ", C.brBlue)} ${msg}`),
  ok: (msg) => console.log(`${timestamp()} ${tag("✓ OK     ", C.brGreen)} ${msg}`),
  warn: (msg) => console.log(`${timestamp()} ${tag("⚠ WARN   ", C.brYellow)} ${msg}`),
  error: (msg) => console.log(`${timestamp()} ${tag("✗ ERROR  ", C.brRed)} ${msg}`),
  socket: (msg) => console.log(`${timestamp()} ${tag("🔌 SOCKET ", C.brCyan)} ${msg}`),
  print: (msg) => console.log(`${timestamp()} ${tag("🖨 PRINT  ", C.brMagenta)} ${msg}`),
  update: (msg) => console.log(`${timestamp()} ${tag("⬆ UPDATE ", C.brYellow)} ${msg}`),
  dedupe: (msg) => console.log(`${timestamp()} ${tag("🔁 DEDUPE ", C.gray)} ${msg}`),
};

// =====================================================================
//  BANNER
// =====================================================================
function printBanner() {
  const line = `${C.brCyan}${"═".repeat(55)}${C.reset}`;
  console.log("");
  console.log(line);
  console.log(`${C.brCyan}║${C.reset}  ${C.bold}${C.brMagenta}🍽  RestaurantOS${C.reset} ${C.dim}—${C.reset} ${C.bold}Agente Local de Impresión${C.reset}        ${C.brCyan}║${C.reset}`);
  console.log(`${C.brCyan}║${C.reset}  ${C.dim}Versión:${C.reset} ${C.bold}${C.brGreen}v${VERSION}${C.reset}                                       ${C.brCyan}║${C.reset}`);
  console.log(line);
  console.log(`${C.dim}  🌐 Backend :${C.reset} ${C.cyan}${URL_BACKEND}${C.reset}`);
  console.log(`${C.dim}  🍳 Cocina  :${C.reset} ${C.yellow}${IP_COCINA}${C.reset} ${C.dim}(puerto ${PUERTO_IMPRESORA})${C.reset}`);
  console.log(`${C.dim}  🍹 Barra   :${C.reset} ${C.yellow}${IP_BARRA}${C.reset} ${C.dim}(puerto ${PUERTO_IMPRESORA})${C.reset}`);
  console.log(line);
  console.log("");
}
printBanner();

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
      log.print(`Conectado a impresora ${C.bold}${ipDestino}${C.reset}`);
      client.write(Buffer.from(bufferData));
      setTimeout(() => {
        client.destroy();
        log.ok(`Ticket enviado a ${C.bold}${ipDestino}${C.reset} ${C.green}✓${C.reset}\n`);
        finish();
      }, 2000);
    });

    client.on("timeout", () => {
      log.warn(`Impresora ${C.bold}${ipDestino}${C.reset} no respondió ${C.dim}(timeout 5s)${C.reset}`);
      client.destroy();
      finish();
    });

    client.on("error", (err) => {
      log.error(`${C.bold}${ipDestino}${C.reset}: ${err.message}`);
      client.destroy();
      finish();
    });
  });
}

function encolarImpresion(ip, buffer) {
  colaImpresion.push({ ip, buffer });
  procesarCola();
}

/**
 * Espera a que la cola de impresion este completamente vacia.
 * Usado antes de aplicar updates para no perder tickets en vuelo.
 * @param {number} timeoutMs Tiempo maximo de espera (default 30s)
 * @returns {Promise<boolean>} true si quedo vacia, false si se agoto el timeout
 */
async function esperarColaVacia(timeoutMs = 30000) {
  const inicio = Date.now();
  while (colaImpresion.length > 0 || procesandoCola) {
    if (Date.now() - inicio > timeoutMs) {
      log.warn(
        `Timeout esperando cola vacia (quedan ${colaImpresion.length} tickets). Procediendo de todos modos.`
      );
      return false;
    }
    await new Promise((r) => setTimeout(r, 500));
  }
  return true;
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
      log.warn(`Release ${C.bold}${version}${C.reset} no contiene ${ASSET_NAME}`);
      return null;
    }
    return { version, downloadUrl: asset.browser_download_url };
  } catch (err) {
    log.error(`Consultando releases: ${err.message}`);
    return null;
  }
}

let actualizandose = false;

/**
 * Verifica y aplica actualizacion si hay una nueva version disponible.
 */
async function verificarYActualizar(forzado = false) {
  if (actualizandose) return;

  log.update(`Verificando actualizaciones... ${C.dim}${forzado ? "(forzado)" : "(automático)"}${C.reset}`);

  const release = await consultarUltimoRelease();
  if (!release) {
    log.warn("No se pudo obtener información de releases");
    return;
  }

  const cmp = compararVersiones(VERSION, release.version);
  if (cmp >= 0) {
    log.ok(`Versión actual ${C.bold}${C.brGreen}v${VERSION}${C.reset} está al día ${C.dim}(última: v${release.version})${C.reset}`);
    return;
  }

  log.update(`${C.bold}${C.brYellow}🎉 Nueva versión disponible: v${release.version}${C.reset} ${C.dim}(actual: v${VERSION})${C.reset}`);
  actualizandose = true;

  try {
    await aplicarActualizacion(release);
  } catch (err) {
    log.error(`Falló la actualización: ${err.message}`);
    actualizandose = false;
  }
}

/**
 * Descarga el nuevo .exe y lanza el script updater que reemplaza el actual.
 */
async function aplicarActualizacion(release) {
  // Solo tiene sentido cuando corre como .exe empacado con pkg
  if (!process.pkg) {
    log.warn("Modo desarrollo (no empacado). Skip de auto-update.");
    return;
  }

  // 1) Notificar al backend que vamos a actualizarnos
  //    El backend puede usar esto para encolar jobs en lugar de emitirlos
  //    durante la ventana de update.
  try {
    if (socket && socket.connected) {
      socket.emit("agent:updating", {
        version_actual: VERSION,
        version_nueva: release.version,
        timestamp: Date.now(),
      });
      log.update(`Backend notificado del update inminente`);
    }
  } catch (e) {
    log.warn(`No se pudo notificar al backend: ${e.message}`);
  }

  // 2) Esperar a que la cola de impresion se vacie (max 30s)
  //    para no perder tickets que esten en vuelo.
  if (colaImpresion.length > 0 || procesandoCola) {
    log.update(
      `Esperando a que terminen ${C.bold}${colaImpresion.length}${C.reset} ticket(s) en cola antes de actualizar...`
    );
    await esperarColaVacia(30000);
    log.ok(`Cola de impresion vacia. Procediendo con el update.`);
  }

  const exeActual = process.execPath;
  const carpeta = path.dirname(exeActual);
  const exeNuevo = path.join(carpeta, "restaurantos-agent.new.exe");
  const exeBackup = path.join(carpeta, "restaurantos-agent.old.exe");
  const updaterBat = path.join(carpeta, "updater.bat");

  log.update(`${C.dim}Descargando${C.reset} ${C.cyan}${release.downloadUrl}${C.reset}`);
  await descargarBinario(release.downloadUrl, exeNuevo);
  log.ok(`Descarga completa: ${C.dim}${exeNuevo}${C.reset}`);

  // Crear el .bat updater
  // Estrategia robusta:
  //  - Loop que espera hasta que el .exe viejo se libere (hasta 30s)
  //  - Usa "move" con validacion via "if exist" en lugar de "rename + errorlevel"
  //  - Lanza el nuevo .exe con PowerShell Start-Process (ventana visible)
  //  - Auto-borrado del .bat sin bloqueo
  const batContent = [
    "@echo off",
    "setlocal",
    "rem RestaurantOS Updater - generado automaticamente",
    "echo.",
    "echo ============================================",
    "echo   Actualizando RestaurantOS Agent...",
    "echo ============================================",
    "echo.",
    "echo Esperando que el agente anterior cierre el archivo...",
    "set RETRIES=0",
    ":waitloop",
    'if not exist "' + exeActual + '" goto skiprename',
    'rem Intentamos mover; si el archivo esta bloqueado, fallara silenciosamente',
    'move /y "' + exeActual + '" "' + exeBackup + '" >nul 2>&1',
    'if not exist "' + exeActual + '" goto renamed',
    "set /a RETRIES+=1",
    "if %RETRIES% geq 30 (",
    "  echo ERROR: el agente anterior sigue bloqueando el archivo despues de 30 intentos.",
    "  echo Abortando actualizacion. El .exe nuevo quedo en restaurantos-agent.new.exe",
    "  pause",
    "  exit /b 1",
    ")",
    "timeout /t 1 /nobreak >nul",
    "goto waitloop",
    ":renamed",
    "echo Archivo viejo movido correctamente.",
    ":skiprename",
    "echo Instalando nueva version...",
    'move /y "' + exeNuevo + '" "' + exeActual + '" >nul',
    'if not exist "' + exeActual + '" (',
    "  echo ERROR: fallo al instalar la nueva version.",
    "  pause",
    "  exit /b 1",
    ")",
    "echo Listo. Lanzando nueva version...",
    "timeout /t 1 /nobreak >nul",
    // Truco para forzar nueva consola visible:
    // - "start" desde un cmd hereda el contexto. Si el cmd padre estaba sin consola,
    //   start no abre ventana visible y el .exe muere por no tener stdout.
    // - explorer.exe SIEMPRE lanza el proceso como hijo de explorer (no del cmd),
    //   por lo que Windows le da una consola fresca y visible al .exe.
    'explorer.exe "' + exeActual + '"',
    "echo Limpiando...",
    "timeout /t 2 /nobreak >nul",
    'if exist "' + exeBackup + '" del /q "' + exeBackup + '"',
    "endlocal",
    // Auto-borrado del .bat sin bloquear
    '(goto) 2>nul & del /q "%~f0"',
  ].join("\r\n");

  fs.writeFileSync(updaterBat, batContent, "utf8");
  log.update(`Updater script creado`);

  log.update(`${C.bold}${C.brYellow}🚀 Lanzando updater y cerrando agente actual...${C.reset}`);
  // Lanzamos cmd.exe /c start "Title" cmd.exe /k <bat>
  //  - El primer "start" abre una nueva ventana de consola visible
  //  - El cmd.exe /k <bat> ejecuta el bat y deja la ventana abierta si falla
  //  - shell:true + detached:true asegura desacople completo del proceso padre
  const cmdLine = `start "RestaurantOS Updater" cmd.exe /c "\"${updaterBat}\""`;
  const child = spawn(cmdLine, {
    shell: true,
    detached: true,
    stdio: "ignore",
    windowsHide: false,
  });
  child.unref();

  // Cierre limpio: desconectar socket primero (ACK del backend, sin zombies)
  // y luego salir del proceso para liberar el .exe.
  setTimeout(() => {
    try {
      if (socket && socket.connected) {
        socket.disconnect();
      }
    } catch (e) {
      // ignorar
    }
    log.update(`${C.dim}Saliendo. El nuevo agente arrancará en unos segundos...${C.reset}`);
    process.exit(0);
  }, 2500);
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
    log.dedupe(`Ticket ${C.bold}COCINA${C.reset} duplicado ignorado`);
    return;
  }
  console.log("");
  console.log(`${C.bgYellow}${C.black}${C.bold}  🍳  NUEVA ORDEN — COCINA  ${C.reset} ${C.dim}→${C.reset} ${C.bold}${IP_COCINA}${C.reset}`);
  encolarImpresion(IP_COCINA, data);
}

function handlerBarra(data) {
  if (esDuplicado(data)) {
    log.dedupe(`Ticket ${C.bold}BARRA${C.reset} duplicado ignorado`);
    return;
  }
  console.log("");
  console.log(`${C.bgMagenta}${C.white}${C.bold}  🍹  NUEVA ORDEN — BARRA   ${C.reset} ${C.dim}→${C.reset} ${C.bold}${IP_BARRA}${C.reset}`);
  encolarImpresion(IP_BARRA, data);
}

function handlerUpdate(payload) {
  log.update(`${C.bold}📡 Comando remoto recibido del backend${C.reset}`);
  if (payload && payload.version) {
    log.update(`${C.dim}Versión solicitada:${C.reset} ${C.bold}v${payload.version}${C.reset}`);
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
  log.socket(`${C.bold}${C.brGreen}● Conectado${C.reset} ${C.dim}(id: ${socket.id})${C.reset}`);
  log.socket(`${C.dim}Escuchando órdenes de Cocina y Barra...${C.reset}\n`);
  socket.emit("agent:hello", { version: VERSION });
});

socket.on("connect_error", (err) => {
  log.error(`Conexión fallida: ${err.message}`);
});

socket.on("disconnect", (reason) => {
  log.warn(`${C.bold}● Desconectado${C.reset} ${C.dim}(${reason})${C.reset} — reintentando...`);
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
  log.error(`${C.bold}FATAL${C.reset} — Excepción no atrapada: ${err.message}`);
  console.error(err);
});

process.on("unhandledRejection", (err) => {
  log.error(`${C.bold}FATAL${C.reset} — Promise rechazada: ${err?.message || err}`);
});

process.stdin.resume();
log.ok(`${C.bold}Sistema activo${C.reset} ${C.dim}— Ctrl+C para salir${C.reset}\n`);
