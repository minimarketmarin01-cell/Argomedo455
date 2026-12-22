/****************************************************************
 *  ARGOMEDO 455 · WORKER (Cloudflare)
 *  ---------------------------------------------------------
 *  PASO 3: tablas D1 + prueba de conexión a Loyverse.
 *  PASO 4: sincronización real del catálogo (Loyverse → D1),
 *          con detección automática del store_id (no hace falta
 *          buscarlo a mano — se detecta solo la primera vez y
 *          queda guardado en D1 para las siguientes veces).
 *
 *  Módulos que vendrán en pasos siguientes (todavía NO están
 *  implementados aquí a propósito, para ir paso a paso):
 *   - Armar pedido (carrito + sugeridos + WhatsApp)
 *   - Recibir mercadería (lote_nuevo) con fecha de vencimiento
 ****************************************************************/

import { crearDB } from "./pg/d1_compat.js";
import { conEspejo, estadoEspejo } from "./pg/espejo.js";
import { crearTransporteSupabase, soloLectura } from "./pg/transporte_supabase.js";
import { iniciarMedicion, resumenUso, appDe } from "./uso.js";
import { atenderEtiquetas } from "./etiquetas.js";
import { exportarSecretos } from "./exportar_secretos.js";
import { hayIA, llamarIA, jsonDeIA, quitarFondoConCloudflare, ajustarColorConIA, embellecerFotoConIA } from "./ia.js";
import { autorizado as migAutorizado, vaciar as migVaciar, paso as migPaso, finalizar as migFinalizar, comparar as migComparar, compararRapido as migCompararRapido, paginaMigracion } from "./pg/migrador.js";

// ============================================================
//  CONFIG
// ============================================================
const LOYVERSE_API = "https://api.loyverse.com/v1.0";
const PAGE = 250; // tamaño de página al paginar listados de Loyverse

// ============================================================
//  CORS + RESPUESTAS
// ============================================================
const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type"
};

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json", ...CORS_HEADERS }
  });
}

// Comprueba que un secreto externo esté cargado ANTES de hacer cualquier trabajo (ver
// plan §7) — si falta, tira un error especial (codigo:'FALTA_SECRETO') que el catch
// del dispatcher principal convierte en {ok:false,codigo,secreto} con HTTP 200, en vez
// de una excepción sin capturar. Las funciones que dependen de una API externa
// (buscar_imagen_producto, quitar_fondo_producto, y el fallback a IA de
// clasificar_producto) llaman esto como primera línea.
function requiereSecreto(env, nombreSecreto, comoConseguirlo) {
  if (env[nombreSecreto]) return;
  const err = new Error("Falta configurar el secreto " + nombreSecreto + " en Cloudflare" + (comoConseguirlo ? " (" + comoConseguirlo + ")" : ""));
  err.codigo = "FALTA_SECRETO";
  err.secreto = nombreSecreto;
  throw err;
}

// ============================================================
//  HELPERS D1
// ============================================================
async function run(env, sql, ...params) {
  const stmt = params.length ? env.DB.prepare(sql).bind(...params) : env.DB.prepare(sql);
  return stmt.run();
}

async function get(env, sql, ...params) {
  const stmt = params.length ? env.DB.prepare(sql).bind(...params) : env.DB.prepare(sql);
  return stmt.first();
}

// Ejecuta muchas sentencias D1 preparadas en un solo viaje (batch), partiendo en trozos
// (chunks) para no exceder límites de D1. Con 3.200+ productos, NUNCA se debe hacer un
// INSERT/UPDATE por producto en loop — eso sería miles de round-trips y sería lentísimo.
async function batchRun(env, stmts, chunkSize = 500) {
  for (let i = 0; i < stmts.length; i += chunkSize) {
    const chunk = stmts.slice(i, i + chunkSize);
    if (chunk.length) await env.DB.batch(chunk);
  }
  return stmts.length;
}

// ============================================================
//  CREAR TABLAS (si no existen) — se ejecuta en cada request al
//  endpoint de setup, es seguro llamarlo varias veces.
// ============================================================
async function asegurarTablas(env) {
  // Catálogo cacheado de Loyverse (evita golpear la API en cada búsqueda).
  await run(env, `CREATE TABLE IF NOT EXISTS productos (
    sku TEXT PRIMARY KEY,
    id_loyverse TEXT,
    variant_id TEXT,
    nombre TEXT,
    categoria TEXT,
    proveedor TEXT,
    barcode TEXT,
    precio REAL,
    costo REAL,
    stock REAL,
    sold_by_weight INTEGER DEFAULT 0,
    track_stock INTEGER DEFAULT 1
  )`);

  // Lotes de mercadería recibida con su fecha de vencimiento.
  await run(env, `CREATE TABLE IF NOT EXISTS vencimientos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha_ingreso TEXT,
    sku TEXT,
    producto TEXT,
    categoria TEXT,
    unidad TEXT,
    lote TEXT,
    cantidad REAL,
    fecha_vencimiento TEXT,
    estado TEXT,
    fecha_revision TEXT,
    revisado_por TEXT
  )`);

  // Productos pedidos a proveedor que aún no han llegado (para el módulo Armar pedido).
  await run(env, `CREATE TABLE IF NOT EXISTS pedidos_pendientes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT,
    sku TEXT,
    barcode TEXT,
    producto TEXT,
    proveedor TEXT,
    cantidad REAL
  )`);

  // Migración: estado del pedido pendiente ('confirmado' al copiar el pedido a
  // WhatsApp, 'recibido' cuando llega la mercadería por Recepción) — permite
  // avisar "Ya pedido a X" en Armar pedido sin borrar el historial al recibir.
  try {
    await run(env, `ALTER TABLE pedidos_pendientes ADD COLUMN estado TEXT DEFAULT 'confirmado'`);
  } catch (e) {
    // ya existía.
  }

  // Registro histórico de acciones (auditoría), útil para depurar y para el historial.
  await run(env, `CREATE TABLE IF NOT EXISTS auditoria (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT,
    accion TEXT,
    sku TEXT,
    producto TEXT,
    categoria TEXT,
    id_loyverse TEXT,
    stock REAL,
    motivo TEXT,
    responsable TEXT
  )`);

  // Configuración simple clave/valor (aquí se guarda el store_id de Loyverse una vez
  // detectado automáticamente, para no tener que volver a consultarlo cada vez).
  await run(env, `CREATE TABLE IF NOT EXISTS config (
    clave TEXT PRIMARY KEY,
    valor TEXT
  )`);

  // Migración: columna con_iva en `productos` (tablas creadas antes de este cambio
  // no la tienen todavía). SQLite/D1 no soporta "ADD COLUMN IF NOT EXISTS", así que
  // se intenta y se ignora el error si ya existe.
  try {
    await run(env, `ALTER TABLE productos ADD COLUMN con_iva INTEGER DEFAULT 0`);
  } catch (e) {
    // ya existía la columna — normal en ejecuciones posteriores a la primera.
  }

  // Migración: columna sector (ubicación física — góndola/bodega/refrigerador).
  try {
    await run(env, `ALTER TABLE productos ADD COLUMN sector TEXT`);
  } catch (e) {
    // ya existía.
  }

  // Migración: imagen_url — foto del producto tal como está cargada en Loyverse
  // (campo item.image_url). Se completa sola en el próximo sync/webhook, no hace
  // falta acción manual.
  try {
    await run(env, `ALTER TABLE productos ADD COLUMN imagen_url TEXT`);
  } catch (e) {
    // ya existía.
  }

  // Mínimo de pedido / empaque configurado a mano por producto (módulo Proveedores
  // → Configuración) — mismo mecanismo que usa Marín 376: 0/NULL en una columna
  // significa "sin override para eso"; si multiplo y empaque quedan en 0 se borra
  // la fila entera (ver accionGuardarMultiploProducto). Pisa el cálculo automático
  // de empaque que hace tag() en el frontend (por nombre de producto) cuando el
  // dueño necesita fijar un mínimo real de compra al proveedor.
  await run(env, `CREATE TABLE IF NOT EXISTS config_multiplo_producto (
    sku TEXT PRIMARY KEY,
    multiplo INTEGER,
    empaque INTEGER,
    palabra TEXT,
    actualizado_en TEXT
  )`);

  // Migración: fecha_retiro en `vencimientos` — distingue el momento en que un
  // lote se retiró físicamente de la góndola (estado "Retirado", pendiente de que
  // el proveedor lo cambie o se confirme como merma) del momento en que se cierra
  // definitivamente (fecha_revision).
  try {
    await run(env, `ALTER TABLE vencimientos ADD COLUMN fecha_retiro TEXT`);
  } catch (e) {
    // ya existía.
  }

  // Migración: columnas de "Descuentos activos" en `vencimientos` — un lote con
  // descuento_activo=1 tiene su precio ya rebajado en Loyverse y se hace
  // seguimiento de cuánto de esa cantidad se vendió o quedó en merma, hasta
  // cerrarse (manual o automático al agotarse o al vencer la fecha).
  const columnasDescuento = [
    "descuento_activo INTEGER DEFAULT 0",
    "precio_original REAL",
    "precio_aplicado REAL",
    "cant_vendida_desc REAL DEFAULT 0",
    "cant_merma_desc REAL DEFAULT 0",
    "fecha_descuento_aplicado TEXT",
    "motivo_cierre TEXT",
    "merma_id INTEGER"
  ];
  for (const col of columnasDescuento) {
    try {
      await run(env, `ALTER TABLE vencimientos ADD COLUMN ${col}`);
    } catch (e) {
      // ya existía.
    }
  }

  // Tabla de mermas — necesaria para que "Descuentos activos" pueda registrar la
  // parte de un lote que termina en merma (no vendida) usando el mismo mecanismo
  // que el resto de la app, sin llevar un conteo paralelo que no aparezca en
  // ningún reporte. Estructura mínima suficiente para este flujo.
  await run(env, `CREATE TABLE IF NOT EXISTS mermas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT,
    sku TEXT,
    producto TEXT,
    categoria TEXT,
    unidad TEXT,
    lote TEXT,
    cantidad REAL,
    costo_unitario REAL,
    costo_total REAL,
    motivo TEXT,
    estado_costo TEXT,
    responsable TEXT,
    origen TEXT
  )`);

  // "Recién llegado": stock que subió directo en Loyverse (no por Recibir mercadería
  // ni por un ajuste hecho desde la app) y todavía no tiene fecha de vencimiento
  // asignada. Se llena sola desde el webhook inventory_levels.update (ver
  // aplicarCambiosInventario) comparando el stock nuevo contra el que ya había en D1.
  await run(env, `CREATE TABLE IF NOT EXISTS llegadas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha_deteccion TEXT,
    sku TEXT,
    nombre TEXT,
    categoria TEXT,
    unidad TEXT,
    stock_antes REAL,
    stock_despues REAL,
    aumento REAL,
    estado TEXT DEFAULT 'pendiente',
    fecha_vencimiento_asignada TEXT,
    fecha_resolucion TEXT
  )`);

  // Clasificación ABC (participación en ventas de los últimos N días, cortes
  // 80/95/100) — se recalcula a pedido (?action=abc_calcular), esta tabla solo
  // guarda el último resultado para no tener que recalcular en cada consulta.
  // Categorías marcadas para gestionarse por "cambio con proveedor" en vez de
  // descuento/merma al vencer (ej. productos en consignación). Puramente
  // informativo por ahora — no cambia el cálculo de prioridad de Vencimientos,
  // que sigue siendo el mismo flujo manual ya en producción.
  // Productos excluidos a mano del módulo "Riesgo de quiebre" (ej. producto de
  // temporada que ya no se va a reponer) — persistido en D1 para que la
  // exclusión sea la misma en todos los celulares, no solo en el que la marcó.
  await run(env, `CREATE TABLE IF NOT EXISTS riesgo_excluidos (
    sku TEXT PRIMARY KEY,
    agregado_en TEXT
  )`);

  // Favoritos de Armar pedido — productos marcados a mano (ej. "los que pido
  // siempre a este proveedor"), persistidos en D1 para que el marcado sea el
  // mismo en todos los celulares. Misma forma que riesgo_excluidos.
  await run(env, `CREATE TABLE IF NOT EXISTS favoritos (
    sku TEXT PRIMARY KEY,
    agregado_en TEXT
  )`);

  await run(env, `CREATE TABLE IF NOT EXISTS config_categorias (
    categoria TEXT PRIMARY KEY,
    tipo TEXT
  )`);

  await run(env, `CREATE TABLE IF NOT EXISTS clasificacion_abc (
    sku TEXT PRIMARY KEY,
    venta_total REAL,
    pct_participacion REAL,
    pct_acumulado REAL,
    clase TEXT,
    periodo_dias INTEGER,
    calculado_en TEXT
  )`);

  // Catálogos reutilizables de proveedores y sectores — permiten buscar y crear
  // nuevos registros desde el formulario sin salir de él, y que queden disponibles
  // para elegir la próxima vez (Módulo 3: Proveedores y sectores).
  await run(env, `CREATE TABLE IF NOT EXISTS proveedores (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    nombre TEXT UNIQUE
  )`);
  await run(env, `CREATE TABLE IF NOT EXISTS sectores (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    nombre TEXT UNIQUE
  )`);

  // Proveedores ADICIONALES de un producto — `productos.proveedor` sigue siendo el
  // proveedor principal (compatibilidad con Recepción, Crear producto, etc.); esta
  // tabla permite asignar proveedores extra al mismo SKU (un producto puede
  // comprarse a más de un proveedor). El producto aparece en Armar pedido y
  // Proveedores para TODOS sus proveedores asignados (principal + extras).
  await run(env, `CREATE TABLE IF NOT EXISTS producto_proveedor_extra (
    sku TEXT NOT NULL,
    proveedor_id INTEGER NOT NULL REFERENCES proveedores(id),
    PRIMARY KEY (sku, proveedor_id)
  )`);

  // Registro de eventos de Webhook ya procesados (Loyverse → Worker). Evita aplicar
  // dos veces el mismo evento si Loyverse lo reintenta o si llega duplicado.
  await run(env, `CREATE TABLE IF NOT EXISTS webhook_eventos (
    event_id TEXT PRIMARY KEY,
    tipo TEXT,
    recibido_en TEXT
  )`);

  // Ventas línea a línea (una fila por sku vendido en un recibo), alimentada en
  // tiempo real por el webhook receipts.update y, para el historial previo a la
  // instalación del webhook, por una sincronización manual (Módulo 4: Armar pedido).
  // Clave única (receipt_id, sku) para poder hacer upsert si Loyverse reenvía el
  // mismo recibo (ej. una devolución que actualiza el original).
  await run(env, `CREATE TABLE IF NOT EXISTS ventas (
    receipt_id TEXT,
    sku TEXT,
    cantidad REAL,
    fecha_venta TEXT,
    PRIMARY KEY (receipt_id, sku)
  )`);
  await run(env, `CREATE INDEX IF NOT EXISTS idx_ventas_fecha ON ventas (fecha_venta)`);

  // Suscripciones Web Push (una fila por celular/navegador que aceptó recibir
  // notificaciones). Se guarda/actualiza desde el frontend justo después de que el
  // usuario acepta el permiso de notificaciones.
  await run(env, `CREATE TABLE IF NOT EXISTS push_subscriptions (
    endpoint TEXT PRIMARY KEY,
    p256dh TEXT,
    auth TEXT,
    creado TEXT
  )`);

  // Log simple de eventos automáticos (avisos push enviados, chequeos programados) —
  // útil para depurar sin acceso directo a los logs de Cloudflare.
  await run(env, `CREATE TABLE IF NOT EXISTS logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT,
    mensaje TEXT
  )`);

  // ==========================================================
  //  FASE 1 — Los Cumpas pasa a usar la estructura de Marín Pedidos
  //  (columnas y tablas nuevas que necesitan las funciones portadas
  //  desde Marín; ver plan "FASE 1" para el detalle de cada una).
  // ==========================================================

  // ventas: ingreso ($) y utilidad ($) por línea — hoy la tabla solo tenía cantidad.
  // Queda en 0 para todo lo histórico (no se hace backfill en esta fase); se completa
  // desde ahora en cada venta nueva (webhook) y en sync_ventas.
  const columnasVentas = ["venta REAL DEFAULT 0", "utilidad REAL DEFAULT 0"];
  for (const col of columnasVentas) {
    try { await run(env, `ALTER TABLE ventas ADD COLUMN ${col}`); } catch (e) { /* ya existía */ }
  }

  // productos: proveedor_id (FK, en paralelo al `proveedor` TEXT existente — modelo dual,
  // ver §4 del plan), descripcion (texto libre de Loyverse) y fecha_creacion.
  const columnasProductos = [
    "proveedor_id INTEGER REFERENCES proveedores(id)",
    "descripcion TEXT",
    "fecha_creacion TEXT"
  ];
  for (const col of columnasProductos) {
    try { await run(env, `ALTER TABLE productos ADD COLUMN ${col}`); } catch (e) { /* ya existía */ }
  }

  // vencimientos: prioridad/acción/precio recomendado que calcula Marín al evaluar cada
  // lote, más de dónde salió el costo usado — hoy Los Cumpas no persiste ninguno de los 5.
  const columnasVencimientosMarin = [
    "prioridad TEXT",
    "accion TEXT",
    "precio_recomendado REAL",
    "costo_usado REAL",
    "costo_origen TEXT",
    "monto_descuento REAL"
  ];
  for (const col of columnasVencimientosMarin) {
    try { await run(env, `ALTER TABLE vencimientos ADD COLUMN ${col}`); } catch (e) { /* ya existía */ }
  }

  // pedidos_pendientes: Marín llama "nombre" a lo que acá se llama "producto" — se agrega
  // sin renombrar la columna existente (se escribe en ambas), más costo/fecha de llegada.
  const columnasPedidosPendientes = [
    "nombre TEXT",
    "canal TEXT",
    "costo_unitario REAL DEFAULT 0",
    "costo_total REAL DEFAULT 0",
    "fecha_llegada_estimada TEXT"
  ];
  for (const col of columnasPedidosPendientes) {
    try { await run(env, `ALTER TABLE pedidos_pendientes ADD COLUMN ${col}`); } catch (e) { /* ya existía */ }
  }

  // riesgo_excluidos: Marín guarda fecha/responsable de la exclusión (Los Cumpas ya tenía
  // agregado_en, que se conserva sin cambios en paralelo).
  const columnasRiesgoExcluidos = ["fecha TEXT", "responsable TEXT"];
  for (const col of columnasRiesgoExcluidos) {
    try { await run(env, `ALTER TABLE riesgo_excluidos ADD COLUMN ${col}`); } catch (e) { /* ya existía */ }
  }

  // Préstamos de mercadería entre Los Cumpas y Marín 376 (ver §6 del plan — el nombre del
  // socio en el frontend es "Marín 376", esta tabla es neutra respecto a esa distinción).
  await run(env, `CREATE TABLE IF NOT EXISTS prestamos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha TEXT NOT NULL,
    sucursal TEXT NOT NULL,
    direccion TEXT NOT NULL,
    sku TEXT NOT NULL,
    producto TEXT,
    cantidad REAL NOT NULL,
    unidad TEXT,
    costo_unitario REAL,
    costo_total REAL,
    estado TEXT NOT NULL DEFAULT 'pendiente',
    fecha_devolucion TEXT,
    responsable TEXT,
    nota TEXT
  )`);

  // Evolución de costo/precio por SKU — no existía ni siquiera como CREATE TABLE en el
  // repo de Marín (vivía solo en su D1 en producción); se diseña completa desde el día
  // uno acá porque es justo el tipo de dato que el futuro proyecto financiero va a
  // necesitar leer (ver "Consideración para futura integración financiera" en el plan).
  await run(env, `CREATE TABLE IF NOT EXISTS historial_precios (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sku TEXT NOT NULL,
    fecha TEXT,
    precio_antes REAL,
    precio_despues REAL,
    costo_antes REAL,
    costo_despues REAL,
    responsable TEXT
  )`);
  await run(env, `CREATE INDEX IF NOT EXISTS idx_historial_precios_sku ON historial_precios (sku)`);


  // Clasificación (proveedor/sector) aprendida por patrón de categoría o de nombre de
  // producto — funciona sin IA (lookup por patrón exacto); solo si no hay patrón
  // aprendido se recurre a IA (§7 del plan).
  await run(env, `CREATE TABLE IF NOT EXISTS producto_clasificacion_aprendida (
    patron TEXT PRIMARY KEY,
    proveedor_id INTEGER,
    sector TEXT,
    actualizado_en TEXT
  )`);

  // Categorías de Loyverse cacheadas con su id real — Mapeo de categorías necesita el id
  // (no solo el nombre que ya guarda productos.categoria) para poder reasignar productos.
  await run(env, `CREATE TABLE IF NOT EXISTS categorias_loyverse (
    id TEXT PRIMARY KEY,
    nombre TEXT
  )`);

  // Vida útil por categoría (días de alerta antes de vencer + tipo de manejo) — más
  // detallada que config_categorias, que se conserva en paralelo sin cambios.
  await run(env, `CREATE TABLE IF NOT EXISTS config_vida_util (
    categoria TEXT PRIMARY KEY,
    dias_alerta INTEGER NOT NULL,
    tipo TEXT NOT NULL,
    nota TEXT
  )`);
  // Semilla — mismos 13 valores que trae Marín (ver d1_config_vida_util.sql). OR IGNORE
  // para no pisar un ajuste manual si esta migración se vuelve a correr.
  const semillaVidaUtil = [
    ["PAN A GRANEL", 2, "corta", null],
    ["VERDURAS y ENSALADAS", 3, "corta", null],
    ["FRUTAS", 3, "corta", null],
    ["PALTA", 4, "corta", null],
    ["JAMONES A GRANEL", 5, "corta", null],
    ["QUESOS EN BARRA", 5, "corta", null],
    ["LA VAQUITA", 5, "corta", null],
    ["SOPROLE", 5, "corta", null],
    ["COLUN", 5, "corta", null],
    ["CONGELADOS", 15, "larga", null],
    ["ABARROTES", 30, "larga", null],
    ["IDEAL", 15, "cambio", "Siempre hacen cambio de producto, nunca rebaja"]
  ];
  for (const [categoria, dias, tipo, nota] of semillaVidaUtil) {
    await run(env, `INSERT OR IGNORE INTO config_vida_util (categoria, dias_alerta, tipo, nota) VALUES (?,?,?,?)`,
      categoria, dias, tipo, nota);
  }

  // Sectores creados a mano que no vinieron de Loyverse — Marín los combina con `sectores`
  // (que ya existe en Los Cumpas) vía una consulta combinada al leer.
  await run(env, `CREATE TABLE IF NOT EXISTS sectores_personalizados (
    nombre TEXT PRIMARY KEY
  )`);

  // ==========================================================
  //  FASE 2 — Los Cumpas se pone al día con los ~90 commits de Marín Pedidos desde
  //  el fork de Fase 1 (ver plan "FASE 2").
  // ==========================================================

  // auditoria: cantidad — sin esto, "eliminar_movimiento_stock" (deshacer una recepción
  // duplicada) no puede saber cuánto revertir. Filas de antes de esta migración quedan
  // con cantidad=NULL y simplemente no son revertibles automáticamente.
  try {
    await run(env, `ALTER TABLE auditoria ADD COLUMN cantidad REAL`);
  } catch (e) { /* ya existía */ }

  // pedidos_pendientes.estado ya admite 'confirmado'/'recibido' (Fase 1) — 'incompleto'
  // es un tercer valor posible, no necesita columna nueva ni migración de datos.

  // ---- Fiados (cuentas por cobrar) — mismo esquema que Marín 376, ver comentario largo
  // junto a procesarFiadosDeReceipts más abajo para el mecanismo completo. ----
  await run(env, `CREATE TABLE IF NOT EXISTS fiados (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cliente_id TEXT,
    receipt_id_loyverse TEXT NOT NULL UNIQUE,
    monto_total REAL NOT NULL,
    estado TEXT NOT NULL DEFAULT 'abierto',
    fecha_hora TEXT NOT NULL
  )`);
  await run(env, "CREATE INDEX IF NOT EXISTS idx_fiados_cliente ON fiados(cliente_id)");
  await run(env, "CREATE INDEX IF NOT EXISTS idx_fiados_estado ON fiados(estado)");
  await run(env, `CREATE TABLE IF NOT EXISTS fiados_lineas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fiado_id INTEGER NOT NULL REFERENCES fiados(id),
    sku TEXT NOT NULL,
    producto_nombre TEXT,
    cantidad REAL NOT NULL,
    precio_unitario REAL NOT NULL,
    receipt_line_item_id TEXT
  )`);
  await run(env, "CREATE INDEX IF NOT EXISTS idx_fiados_lineas_fiado ON fiados_lineas(fiado_id)");
  await run(env, `CREATE TABLE IF NOT EXISTS pagos_fiado (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cliente_id TEXT,
    fiado_id INTEGER NOT NULL REFERENCES fiados(id),
    monto REAL NOT NULL,
    fecha_hora TEXT NOT NULL,
    metodo_pago TEXT NOT NULL,
    receipt_id_loyverse_abono TEXT NOT NULL,
    receipt_line_item_id_abono TEXT
  )`);
  await run(env, "CREATE INDEX IF NOT EXISTS idx_pagos_fiado_cliente ON pagos_fiado(cliente_id)");
  await run(env, "CREATE INDEX IF NOT EXISTS idx_pagos_fiado_fiado ON pagos_fiado(fiado_id)");
  // Migración: columna agregada después de que pagos_fiado ya existía en producción (mismo
  // patrón que receipt_line_item_id en fiados_lineas) — guarda el id de línea del recibo de
  // ABONO en Loyverse, necesario para poder deshacer un cobro (accionFiadosDeshacerCobro) con
  // un reembolso real puntual. Pagos anteriores a este cambio quedan con esta columna en NULL
  // — deshacerlos usa un camino de respaldo sin reembolso automático en Loyverse.
  try { await run(env, "ALTER TABLE pagos_fiado ADD COLUMN receipt_line_item_id_abono TEXT"); } catch (e) { /* ya existe */ }
  // Marca los reembolsos que accionFiadosEliminarLinea ya generó y aplicó a mano — así, cuando
  // el webhook de ESE MISMO reembolso llegue después, revertirFiadoPorRefund lo reconoce y no
  // lo vuelve a aplicar (evita descontar el saldo del fiado dos veces por el mismo reembolso).
  await run(env, `CREATE TABLE IF NOT EXISTS fiados_refunds_linea_manual (
    receipt_refund_numero TEXT PRIMARY KEY,
    fiado_id INTEGER NOT NULL,
    creado TEXT NOT NULL
  )`);
  // Configuración de Fiados (nombre del método de pago dedicado a fiar, SKU del ítem "Abono
  // Fiado", payment_type_id real de cada método) — a diferencia de Marín, que los hardcodea
  // como constantes de código, acá se guardan en la tabla `config` genérica que ya existe
  // (mismo patrón que store_id/iva_tax_id, claves con prefijo fiados_ para no chocar) vía
  // ?action=fiados_configurar, para no depender de un redeploy si el dueño cambia algo en su
  // cuenta de Loyverse.
}

// ============================================================
//  WEB PUSH (notificaciones aunque la app esté cerrada)
// ============================================================
// Implementación con Web Crypto API nativa del Worker (crypto.subtle) — sin
// librerías npm, porque los paquetes de "web-push" están pensados para Node.js y
// no corren tal cual en el runtime de Cloudflare Workers. Sigue el estándar
// RFC 8291 (cifrado del mensaje) + RFC 8292 (VAPID, para que el navegador sepa
// que el push viene de nuestro servidor).
//
// Requiere 2 Secrets en Cloudflare: VAPID_PUBLIC_KEY y VAPID_PRIVATE_KEY (el par
// se genera UNA vez y no debe cambiar, o las suscripciones existentes dejan de
// funcionar y cada celular tendría que volver a aceptar notificaciones).

function base64UrlToUint8Array(base64url) {
  const base64 = base64url.replace(/-/g, "+").replace(/_/g, "/");
  const pad = base64.length % 4 === 0 ? "" : "=".repeat(4 - (base64.length % 4));
  const raw = atob(base64 + pad);
  const arr = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) arr[i] = raw.charCodeAt(i);
  return arr;
}
function uint8ArrayToBase64Url(bytes) {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

// Firma un JWT ES256 (VAPID) para autenticar el envío ante el servicio push del
// navegador (FCM para Chrome/Android, etc.) — válido por un tiempo corto, se
// genera fresco en cada envío.
async function vapidGenerarJWT(env, audience) {
  const header = { typ: "JWT", alg: "ES256" };
  const payload = {
    aud: audience, // origen del servicio push (ej. https://fcm.googleapis.com)
    exp: Math.floor(Date.now() / 1000) + 12 * 3600,
    sub: "mailto:soporte@loscumpas.cl"
  };
  const encHeader = uint8ArrayToBase64Url(new TextEncoder().encode(JSON.stringify(header)));
  const encPayload = uint8ArrayToBase64Url(new TextEncoder().encode(JSON.stringify(payload)));
  const unsigned = encHeader + "." + encPayload;

  const privKeyRaw = base64UrlToUint8Array(env.VAPID_PRIVATE_KEY);
  const jwk = {
    kty: "EC", crv: "P-256", d: uint8ArrayToBase64Url(privKeyRaw),
    x: env.VAPID_PUBLIC_KEY ? uint8ArrayToBase64Url(base64UrlToUint8Array(env.VAPID_PUBLIC_KEY).slice(1, 33)) : undefined,
    y: env.VAPID_PUBLIC_KEY ? uint8ArrayToBase64Url(base64UrlToUint8Array(env.VAPID_PUBLIC_KEY).slice(33, 65)) : undefined,
    ext: true
  };
  const cryptoKey = await crypto.subtle.importKey("jwk", jwk, { name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]);
  const sig = await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, cryptoKey, new TextEncoder().encode(unsigned));
  return unsigned + "." + uint8ArrayToBase64Url(new Uint8Array(sig));
}

// Cifra el mensaje según RFC 8291 (aes128gcm) usando la clave pública y el "auth
// secret" que el navegador entregó al suscribirse (guardados en push_subscriptions).
async function webPushCifrarPayload(mensajeTexto, p256dh, authSecret) {
  const enc = new TextEncoder();
  const mensajeBytes = enc.encode(mensajeTexto);

  const userPublicKeyBytes = base64UrlToUint8Array(p256dh);
  const authSecretBytes = base64UrlToUint8Array(authSecret);

  const serverKeyPair = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveBits"]);
  const serverPublicKeyRaw = new Uint8Array(await crypto.subtle.exportKey("raw", serverKeyPair.publicKey));

  const userPublicKey = await crypto.subtle.importKey("raw", userPublicKeyBytes, { name: "ECDH", namedCurve: "P-256" }, false, []);
  const sharedSecretBits = await crypto.subtle.deriveBits({ name: "ECDH", public: userPublicKey }, serverKeyPair.privateKey, 256);
  const sharedSecret = new Uint8Array(sharedSecretBits);

  const salt = crypto.getRandomValues(new Uint8Array(16));

  // HKDF de dos pasos según RFC 8291 — deriva el "pseudo random key" (PRK)
  // combinado con el auth secret, luego los parámetros finales de cifrado.
  async function hkdf(saltBytes, ikm, infoBytes, length) {
    const key = await crypto.subtle.importKey("raw", ikm, "HKDF", false, ["deriveBits"]);
    const bits = await crypto.subtle.deriveBits(
      { name: "HKDF", hash: "SHA-256", salt: saltBytes, info: infoBytes }, key, length * 8
    );
    return new Uint8Array(bits);
  }
  const authInfo = enc.encode("WebPush: info\0");
  const authInfoFull = new Uint8Array([...authInfo, ...userPublicKeyBytes, ...serverPublicKeyRaw]);
  const prk = await hkdf(authSecretBytes, sharedSecret, authInfoFull, 32);

  const cekInfo = enc.encode("Content-Encoding: aes128gcm\0");
  const cek = await hkdf(salt, prk, cekInfo, 16);
  const nonceInfo = enc.encode("Content-Encoding: nonce\0");
  const nonce = await hkdf(salt, prk, nonceInfo, 12);

  // Registro (record) según aes128gcm: 2 bytes de padding delimiter al final del
  // texto plano — suficiente para mensajes cortos como los nuestros.
  const paddedPlaintext = new Uint8Array([...mensajeBytes, 0x02]);
  const aesKey = await crypto.subtle.importKey("raw", cek, "AES-GCM", false, ["encrypt"]);
  const ciphertext = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, aesKey, paddedPlaintext));

  // Header binario aes128gcm: salt(16) + record size(4, big-endian) + keyid length(1) + keyid
  const recordSize = 4096;
  const header = new Uint8Array(16 + 4 + 1 + serverPublicKeyRaw.length);
  header.set(salt, 0);
  new DataView(header.buffer).setUint32(16, recordSize, false);
  header[20] = serverPublicKeyRaw.length;
  header.set(serverPublicKeyRaw, 21);

  return new Uint8Array([...header, ...ciphertext]);
}

// Envía una notificación a UNA suscripción guardada. Devuelve { ok, status,
// expirada } — expirada=true significa que el navegador invalidó esa suscripción
// (celular desinstaló la app, borró datos, etc.) y conviene eliminarla.
async function webPushEnviar(env, sub, titulo, cuerpo, urlDestino) {
  try {
    const mensaje = JSON.stringify({ title: titulo, body: cuerpo, url: urlDestino || "./" });
    const payloadCifrado = await webPushCifrarPayload(mensaje, sub.p256dh, sub.auth);

    const endpointUrl = new URL(sub.endpoint);
    const audience = endpointUrl.protocol + "//" + endpointUrl.host;
    const jwt = await vapidGenerarJWT(env, audience);

    const res = await fetch(sub.endpoint, {
      method: "POST",
      headers: {
        "Authorization": "vapid t=" + jwt + ", k=" + env.VAPID_PUBLIC_KEY,
        "Content-Encoding": "aes128gcm",
        "Content-Type": "application/octet-stream",
        "TTL": "86400" // el servicio push puede guardar el mensaje hasta 24h si el celular está apagado/sin señal
      },
      body: payloadCifrado
    });
    if (res.status === 404 || res.status === 410) return { ok: false, status: res.status, expirada: true };
    return { ok: res.ok, status: res.status, expirada: false };
  } catch (e) {
    return { ok: false, status: 0, expirada: false, error: e.message };
  }
}

// Guarda o actualiza la suscripción push de este celular/navegador.
async function accionGuardarSuscripcionPush(env, payload) {
  const sub = payload && payload.subscription;
  if (!sub || !sub.endpoint || !sub.keys) throw new Error("Suscripción inválida");
  await run(env,
    `INSERT INTO push_subscriptions (endpoint, p256dh, auth, creado)
     VALUES (?, ?, ?, ?)
     ON CONFLICT(endpoint) DO UPDATE SET p256dh=excluded.p256dh, auth=excluded.auth`,
    sub.endpoint, sub.keys.p256dh, sub.keys.auth, fechaDDMMAAAA()
  );
  return { ok: true };
}
async function accionQuitarSuscripcionPush(env, payload) {
  const endpoint = payload && payload.endpoint;
  if (!endpoint) throw new Error("Falta el endpoint de la suscripción");
  await run(env, "DELETE FROM push_subscriptions WHERE endpoint = ?", endpoint);
  return { ok: true };
}

// Manda la misma notificación a TODOS los celulares suscritos — si alguna
// suscripción resulta expirada, se borra de la tabla en el mismo paso.
async function webPushEnviarATodos(env, titulo, cuerpo, urlDestino) {
  const { results: subs } = await env.DB.prepare("SELECT * FROM push_subscriptions").all();
  let enviados = 0, expiradas = 0;
  for (const sub of subs) {
    const r = await webPushEnviar(env, sub, titulo, cuerpo, urlDestino);
    if (r.ok) enviados++;
    if (r.expirada) { expiradas++; try { await run(env, "DELETE FROM push_subscriptions WHERE endpoint = ?", sub.endpoint); } catch (_) {} }
  }
  return { enviados, expiradas, total: subs.length };
}

async function logMsg(env, mensaje) {
  try { await run(env, "INSERT INTO logs (fecha, mensaje) VALUES (?, ?)", fechaHoraDDMMAAAA(), mensaje); } catch (_) {}
}


function chileNowParts() {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "America/Santiago", day: "2-digit", month: "2-digit", year: "numeric",
    hour: "2-digit", minute: "2-digit", hour12: false
  }).formatToParts(new Date());
  const get = t => parts.find(p => p.type === t).value;
  return { dd: get("day"), mm: get("month"), yyyy: get("year"), hh: get("hour"), mi: get("minute") };
}
function fechaDDMMAAAA() {
  const p = chileNowParts();
  return p.dd + "/" + p.mm + "/" + p.yyyy;
}
// Formato ISO (YYYY-MM-DD) — solo se usa internamente para poder comparar y filtrar
// fechas en SQL con `>=`/`<=` (el DD/MM/AAAA que ve el usuario no ordena bien como texto).
function fechaISO(date) {
  const d = date || new Date();
  const p = new Intl.DateTimeFormat("en-CA", { timeZone: "America/Santiago", year: "numeric", month: "2-digit", day: "2-digit" }).formatToParts(d);
  const get = t => p.find(x => x.type === t).value;
  return get("year") + "-" + get("month") + "-" + get("day");
}
function fechaHoraDDMMAAAA() {
  const p = chileNowParts();
  return p.dd + "/" + p.mm + "/" + p.yyyy + " " + p.hh + ":" + p.mi;
}
// Valida "DD/MM/AAAA" y devuelve un objeto Date, o null si no es válida.
function parseFechaDDMMAAAA(s) {
  const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})$/.exec(String(s || "").trim());
  if (!m) return null;
  const d = new Date(+m[3], +m[2] - 1, +m[1]);
  if (d.getFullYear() !== +m[3] || d.getMonth() !== +m[2] - 1 || d.getDate() !== +m[1]) return null; // rechaza 31/02, etc.
  return d;
}


// ============================================================
//  PRUEBA DE CONEXIÓN A LOYVERSE
//  Trae los datos de la(s) tienda(s) asociadas al token — si esto
//  responde bien, confirma que LOYVERSE_API_TOKEN es válido.
// ============================================================
async function probarLoyverse(env) {
  const res = await fetch(LOYVERSE_API + "/stores", {
    headers: { "Authorization": "Bearer " + env.LOYVERSE_API_TOKEN }
  });
  if (!res.ok) {
    const texto = await res.text();
    throw new Error("Loyverse respondió " + res.status + ": " + texto);
  }
  return res.json();
}

// ============================================================
//  LOYVERSE — helpers genéricos de lectura
// ============================================================
// GET simple (una página), con reintento automático si Loyverse responde
// "too many requests" (429) o un error temporal de servidor (5xx).
// Timeout de las llamadas a Loyverse (portado de Marín 376) — sin esto, un fetch()
// colgado dejaba el Worker esperando para siempre y el frontend con "Guardando…" pegado.
const LOYVERSE_TIMEOUT_MS = 12000;

async function loyverseGet(env, endpoint, params, intento = 0) {
  const qs = new URLSearchParams();
  Object.keys(params || {}).forEach(k => {
    if (params[k] !== null && params[k] !== undefined && params[k] !== "") qs.set(k, params[k]);
  });
  const res = await fetch(LOYVERSE_API + endpoint + "?" + qs.toString(), {
    headers: { "Authorization": "Bearer " + env.LOYVERSE_API_TOKEN },
    signal: AbortSignal.timeout(LOYVERSE_TIMEOUT_MS)
  });
  if (res.status === 429 || res.status >= 500) {
    if (intento >= 5) throw new Error(endpoint + " HTTP " + res.status + " tras 5 reintentos");
    await new Promise(r => setTimeout(r, 1500 * (intento + 1)));
    return loyverseGet(env, endpoint, params, intento + 1);
  }
  if (!res.ok) throw new Error(endpoint + " HTTP " + res.status + ": " + (await res.text()).slice(0, 200));
  return res.json();
}

// GET con paginación automática (sigue el "cursor" hasta traer todo).
async function loyverseGetAll(env, endpoint, key, extra) {
  let all = [], cursor = null;
  do {
    const params = Object.assign({ limit: PAGE }, extra || {});
    if (cursor) params.cursor = cursor;
    const data = await loyverseGet(env, endpoint, params);
    all = all.concat(data[key] || []);
    cursor = data.cursor || null;
  } while (cursor);
  return all;
}

// ============================================================
//  LOYVERSE — helpers de ESCRITURA (afectan datos reales de la tienda)
// ============================================================
// /inventory manda el stock ABSOLUTO que debe quedar (stock_after), así que repetir la llamada es seguro: ante un 429 o un
// error 5xx pasajero de Loyverse se reintenta hasta 3 veces (antes, un solo 500 dejaba la recepción sin sumar el stock y había
// que repetirla a mano). El resto de los endpoints (crear/editar artículos) NO se reintentan: repetirlos podría duplicar.
async function loyversePost(env, endpoint, body) {
  const intentos = endpoint === "/inventory" ? 3 : 1;
  for (let i = 1; ; i++) {
    const res = await fetch(LOYVERSE_API + endpoint, {
      method: "POST",
      headers: { "Authorization": "Bearer " + env.LOYVERSE_API_TOKEN, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(LOYVERSE_TIMEOUT_MS)
    });
    if (res.ok) return res.json();
    if (i < intentos && (res.status === 429 || res.status >= 500)) { await new Promise(r => setTimeout(r, 700 * i)); continue; }
    throw new Error(endpoint + " HTTP " + res.status + ": " + (await res.text()).slice(0, 200));
  }
}

// Stock fresco de UNA variante — se usa antes de sumar/restar, para no trabajar
// con un valor cacheado y viejo de D1 que podría causar descuadres.
async function stockFrescoDeVariante(env, storeId, variantId) {
  const data = await loyverseGet(env, "/inventory", { store_id: storeId, variant_ids: variantId });
  const nivel = (data.inventory_levels || []).find(x => x.variant_id === variantId);
  return nivel ? nivel.in_stock : null;
}

// Suma cantidad al stock actual de un producto (lee fresco de Loyverse, escribe el
// nuevo total, y refleja el cambio también en la caché D1 `productos`).
//   opts.clampBaseNegativo — si true, un stock de partida negativo se trata como 0
//   antes de sumar. Uso EXCLUSIVO de recepción de mercadería (accionLoteNuevo): recibir
//   nunca debe dejar el stock más negativo del que ya estaba. El resto de los llamadores
//   (ajuste de stock, retiro de góndola, merma) opera sobre el stock REAL sin recortar,
//   porque ya calculan su delta a partir del valor verdadero (ej. "Cantidad exacta" en
//   Ajustar stock necesita el stock real para aterrizar justo en lo contado).
async function sumarStockLoyverse(env, productoRow, cantidad, opts) {
  opts = opts || {};
  if (!productoRow.track_stock) return { ok: false, motivo: "producto sin seguimiento de inventario ('Activar inventario' primero)" };
  if (!productoRow.variant_id) return { ok: false, motivo: "falta variant_id (vuelve a sincronizar el catálogo)" };

  const { storeId } = await obtenerStoreId(env);
  const stockActual = await stockFrescoDeVariante(env, storeId, productoRow.variant_id);
  if (stockActual == null) return { ok: false, motivo: "Loyverse no devolvió inventario para este producto" };

  // El RESULTADO de una resta grande sí puede seguir dando negativo (ej. stock=0 y se
  // resta 5 → queda en -5); esto no se recorta nunca, solo el PUNTO DE PARTIDA, y solo
  // cuando opts.clampBaseNegativo lo pide.
  const base = opts.clampBaseNegativo ? Math.max(0, stockActual) : stockActual;
  const nuevoStock = Math.round((base + cantidad) * 1000) / 1000;
  await loyversePost(env, "/inventory", {
    inventory_levels: [{ variant_id: productoRow.variant_id, store_id: storeId, stock_after: nuevoStock }]
  });
  await run(env, "UPDATE productos SET stock = ? WHERE sku = ?", nuevoStock, productoRow.sku);
  return { ok: true, antes: stockActual, despues: nuevoStock };
}

// Actualiza costo y/o precio de venta de un producto en Loyverse. Loyverse requiere
// reenviar el ítem completo con la variante modificada (no acepta un PATCH parcial
// de un solo campo), así que primero se lee el ítem entero y se modifica en memoria.
async function actualizarPrecioCostoLoyverse(env, idLoyverse, variantId, precioNuevo, costoNuevo) {
  const { storeId } = await obtenerStoreId(env);
  const item = await loyverseGet(env, "/items/" + idLoyverse, {});
  const variantes = (item.variants || []).map(v => {
    if (v.variant_id !== variantId) return v;
    const copia = Object.assign({}, v);
    if (costoNuevo != null) copia.cost = costoNuevo;
    if (precioNuevo != null) {
      // Loyverse rechaza default_price si default_pricing_type es "VARIABLE" (precio
      // libre en caja). Si el usuario está fijando un precio desde la app, eso implica
      // que quiere un precio fijo — se cambia el tipo a FIXED junto con el valor, para
      // no mandar una combinación que la API considera inválida.
      copia.default_pricing_type = "FIXED";
      copia.default_price = precioNuevo;
      // Loyverse usa el precio a nivel de TIENDA (stores[].price) para vender, no
      // default_price, cuando existe un override "FIXED" para esa tienda — que es
      // justo lo que se crea en accionCrearProducto. Si solo se actualiza
      // default_price, el precio de venta real en caja no cambia. Por eso hay que
      // tocar también la entrada de stores[] correspondiente a esta tienda.
      const stores = (v.stores || []).map(s =>
        s.store_id === storeId ? Object.assign({}, s, { price: precioNuevo, pricing_type: "FIXED" }) : s
      );
      if (!stores.some(s => s.store_id === storeId)) {
        stores.push({ store_id: storeId, price: precioNuevo, pricing_type: "FIXED", available_for_sale: true });
      }
      copia.stores = stores;
    }
    return copia;
  });
  await loyversePost(env, "/items", Object.assign({}, item, { variants: variantes }));
}


//  Si la cuenta tiene más de una tienda, se usa la primera y se
//  avisa en la respuesta (por si en el futuro hace falta elegir).
// ============================================================
async function obtenerStoreId(env) {
  const guardado = await get(env, "SELECT valor FROM config WHERE clave = 'store_id'");
  if (guardado && guardado.valor) return { storeId: guardado.valor, detectadoAhora: false, totalTiendas: null };

  const data = await probarLoyverse(env);
  const tiendas = data.stores || [];
  if (!tiendas.length) throw new Error("Loyverse no devolvió ninguna tienda para este token.");

  const storeId = tiendas[0].id;
  await run(env, "INSERT INTO config (clave, valor) VALUES ('store_id', ?) ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor", storeId);
  return { storeId, detectadoAhora: true, totalTiendas: tiendas.length, nombreTienda: tiendas[0].name };
}

// Encuentra el impuesto "IVA" ya configurado en el Back Office de Loyverse (Loyverse
// no permite crear impuestos por API, solo asignarlos — por eso debe existir de
// antemano en la cuenta). Se cachea en D1 igual que el store_id, para no consultar
// /taxes en cada creación de producto. Prioriza por nombre "IVA", luego por tasa 19%,
// y como último recurso usa el único impuesto configurado si solo hay uno.
async function obtenerIvaTaxId(env, forzarRefresco) {
  if (!forzarRefresco) {
    const guardado = await get(env, "SELECT valor FROM config WHERE clave = 'iva_tax_id'");
    if (guardado && guardado.valor) return guardado.valor;
  }

  const taxes = await loyverseGetAll(env, "/taxes", "taxes");
  if (!taxes.length) throw new Error("No hay ningún impuesto configurado en Loyverse Back Office (crea el IVA 19% ahí primero)");

  let iva = taxes.find(t => /iva/i.test(t.name || ""));
  if (!iva) iva = taxes.find(t => Math.abs((Number(t.rate) || 0) - 0.19) < 0.005 || Math.abs((Number(t.rate) || 0) - 19) < 0.5);
  if (!iva && taxes.length === 1) iva = taxes[0];
  if (!iva) throw new Error("No se pudo identificar cuál impuesto es el IVA en Loyverse (revisa nombre/tasa en Back Office)");

  await run(env, "INSERT INTO config (clave, valor) VALUES ('iva_tax_id', ?) ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor", iva.id);
  return iva.id;
}

// ============================================================
//  SINCRONIZAR CATÁLOGO COMPLETO (Loyverse → D1)
//  Trae items + categorías + inventario y guarda/actualiza la
//  tabla `productos`. Proveedor y Sector son campos propios de la
//  app (no existen en Loyverse) — nunca se pisan aquí: si el
//  producto ya existía, conservan el valor que ya tenían en D1.
// ============================================================
async function sincronizarCatalogo(env) {
  await asegurarTablas(env); // por si la columna con_iva u otra migración aún no se aplicó
  const { storeId } = await obtenerStoreId(env);

  const [items, categorias, inventario] = await Promise.all([
    loyverseGetAll(env, "/items", "items"),
    loyverseGetAll(env, "/categories", "categories"),
    loyverseGetAll(env, "/inventory", "inventory_levels", { store_id: storeId })
  ]);

  const mapaCategorias = {};
  categorias.forEach(c => { mapaCategorias[c.id] = c.name; });

  const mapaStock = {};
  inventario.forEach(x => { mapaStock[x.variant_id] = x.in_stock; });

  // Se necesita el id del impuesto IVA para saber, producto por producto, si lo
  // tiene activado o no (para mostrar el botón "Activar IVA" en la app). Si no se
  // puede detectar (ej. no está configurado en Loyverse Back Office todavía), se
  // sigue sincronizando igual pero con_iva queda en 0 para todos.
  let ivaTaxId = null;
  try { ivaTaxId = await obtenerIvaTaxId(env); } catch (e) { /* se avisa solo al crear/activar, no bloquea el sync */ }

  // Solo se escriben los productos NUEVOS o que cambiaron (antes se reescribían los ~3.000 productos en CADA
  // sincronización: eso agotó el límite diario gratuito de filas escritas de D1).
  const _igual = (a, b) => String(a == null ? "" : a) === String(b == null ? "" : b);
  const _igualN = (a, b) => (a == null && b == null) || (a != null && b != null && Number(a) === Number(b));
  const existentes = {};
  ((await env.DB.prepare("SELECT sku, id_loyverse, variant_id, nombre, categoria, barcode, precio, costo, stock, sold_by_weight, track_stock, con_iva, imagen_url FROM productos").all()).results || [])
    .forEach(r => { existentes[r.sku] = r; });
  const stmts = [];
  const saltados = [];
  items.forEach(it => {
    const v = (it.variants && it.variants[0]) ? it.variants[0] : null;
    if (!v || !v.sku) {
      saltados.push(it.item_name || "(sin nombre)");
      return;
    }
    let precio = v.default_price;
    if (v.stores && v.stores[0] && v.stores[0].price != null) precio = v.stores[0].price;
    const stock = mapaStock[v.variant_id] != null ? mapaStock[v.variant_id] : null;
    const peso = !!(it.sold_by_weight || it.soldByWeight);
    const conIva = ivaTaxId ? (Array.isArray(it.tax_ids) && it.tax_ids.includes(ivaTaxId)) : false;

    const catNom = mapaCategorias[it.category_id] || "SIN CATEGORÍA";
    const ex = existentes[v.sku];
    if (ex && _igual(ex.id_loyverse, it.id) && _igual(ex.variant_id, v.variant_id) && _igual(ex.nombre, it.item_name) &&
        _igual(ex.categoria, catNom) && _igual(ex.barcode, v.barcode || "") && _igualN(ex.precio, precio || 0) && _igualN(ex.costo, v.cost || 0) &&
        _igualN(ex.stock, stock) && _igualN(ex.sold_by_weight, peso ? 1 : 0) && _igualN(ex.track_stock, it.track_stock ? 1 : 0) &&
        _igualN(ex.con_iva, conIva ? 1 : 0) && _igual(ex.imagen_url, it.image_url || null)) return;
    // ON CONFLICT: si el sku ya existe en D1, NO se toca `proveedor` ni `sector`
    // (columnas que esta sentencia ni siquiera incluye) — solo se refrescan los
    // datos que sí vienen de Loyverse.
    stmts.push(env.DB.prepare(
      `INSERT INTO productos (sku, id_loyverse, variant_id, nombre, categoria, barcode, precio, costo, stock, sold_by_weight, track_stock, con_iva, imagen_url)
       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
       ON CONFLICT(sku) DO UPDATE SET
         id_loyverse=excluded.id_loyverse, variant_id=excluded.variant_id, nombre=excluded.nombre,
         categoria=excluded.categoria, barcode=excluded.barcode, precio=excluded.precio,
         costo=excluded.costo, stock=excluded.stock, sold_by_weight=excluded.sold_by_weight,
         track_stock=excluded.track_stock, con_iva=excluded.con_iva, imagen_url=excluded.imagen_url`
    ).bind(v.sku, it.id, v.variant_id, it.item_name, mapaCategorias[it.category_id] || "SIN CATEGORÍA",
      v.barcode || "", precio || 0, v.cost || 0, stock, peso ? 1 : 0, it.track_stock ? 1 : 0, conIva ? 1 : 0, it.image_url || null));
  });

  await batchRun(env, stmts, 500);

  // --------------------------------------------------------
  // ELIMINAR de D1 los productos que ya no existen en Loyverse
  // (borrados desde Loyverse Back Office o desde el POS). Sin esto,
  // un producto eliminado en Loyverse seguía apareciendo para
  // siempre en la app, porque la caché D1 solo se actualizaba/
  // insertaba pero nunca se depuraba.
  //
  // Salvaguarda: si por algún corte/error parcial de la API de
  // Loyverse `items` viniera vacío o incompleto, NO se debe vaciar
  // el catálogo entero por error. Por eso solo se ejecuta el borrado
  // si los "candidatos a eliminar" son una fracción razonable del
  // catálogo actual (máx. 40%, y solo si ya había al menos 10
  // productos guardados) — si supera ese umbral, se aborta el
  // borrado y se avisa en la respuesta para revisar a mano.
  // --------------------------------------------------------
  const skusVigentes = new Set(
    items.map(it => (it.variants && it.variants[0] && it.variants[0].sku) || null).filter(Boolean)
  );

  const existentesEnD1 = await env.DB.prepare("SELECT sku, nombre, id_loyverse FROM productos").all();
  const filasD1 = existentesEnD1.results || [];
  const aEliminar = filasD1.filter(p => !skusVigentes.has(p.sku));

  let eliminados = { total: 0, nombres: [], abortado: false, motivoAborto: null };

  if (aEliminar.length > 0) {
    const umbral = Math.max(0.4 * filasD1.length, 0); // no más del 40% del catálogo actual
    if (filasD1.length >= 10 && aEliminar.length > umbral) {
      eliminados.abortado = true;
      eliminados.motivoAborto =
        "Se detectaron " + aEliminar.length + " de " + filasD1.length + " productos como 'ya no están en Loyverse', " +
        "lo cual supera el 40% del catálogo — por seguridad NO se borró nada automáticamente " +
        "(podría ser un corte/error temporal de la API de Loyverse, no borrados reales). Revisa manualmente o vuelve a sincronizar.";
    } else {
      const delStmts = aEliminar.map(p => env.DB.prepare("DELETE FROM productos WHERE sku = ?").bind(p.sku));
      await batchRun(env, delStmts, 500);

      const audStmts = aEliminar.map(p => env.DB.prepare(
        `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
         VALUES (?,?,?,?,?,?,?,?,?)`
      ).bind(fechaHoraDDMMAAAA(), "eliminado_en_loyverse", p.sku, p.nombre, "", p.id_loyverse, null,
        "Producto ya no existe en Loyverse — eliminado automáticamente de la app al sincronizar", "sync"));
      await batchRun(env, audStmts, 500);

      eliminados.total = aEliminar.length;
      eliminados.nombres = aEliminar.slice(0, 10).map(p => p.nombre);
    }
  }

  return {
    totalLoyverse: items.length,
    guardados: stmts.length,
    saltados: saltados.length,
    ejemplosSaltados: saltados.slice(0, 10),
    eliminados
  };
}

// Marca en `config` el momento del último cambio real en `productos`. El frontend
// consulta esto cada cierto tiempo (polling liviano) para saber si debe refrescar
// su copia local del catálogo, sin tener que revisar producto por producto.
// Además hay una segunda marca, `version_completa`, que cambia con todo MENOS con las ventas y el stock que llegan de
// Loyverse (lo más frecuente): si solo cambió la primera, a la app le basta el refresco liviano (?action=panel_ligero,
// unos 70 KB) en vez del panel completo (~1,5 MB). Ante la duda se marca completo (soloStock = false).
async function marcarCatalogoActualizado(env, soloStock = false) {
  const ahora = new Date().toISOString();
  if (soloStock) await run(env, "INSERT INTO config (clave, valor) VALUES ('catalogo_actualizado_en', ?) ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor", ahora);
  else await run(env, "INSERT INTO config (clave, valor) VALUES ('catalogo_actualizado_en', ?), ('version_completa', ?) ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor", ahora, ahora);

  // Avisa en el momento (SSE) a todos los celulares conectados — sin esto igual se
  // enterarían en el próximo sondeo de respaldo, pero así queda instantáneo. Si el
  // binding del Durable Object todavía no está desplegado, no rompe nada: el sondeo
  // de respaldo sigue funcionando igual.
  if (env.REALTIME_HUB) {
    try {
      const id = env.REALTIME_HUB.idFromName("global");
      const stub = env.REALTIME_HUB.get(id);
      await stub.fetch("https://internal/broadcast", {
        method: "POST",
        body: JSON.stringify(soloStock ? { actualizadoEn: ahora, soloStock: true } : { actualizadoEn: ahora, versionCompleta: ahora })
      });
    } catch (e) { /* silencioso: el sondeo de respaldo cubre este caso igual */ }
  }
}

// Solo ventas nuevas (sin devoluciones ni anulaciones, que pueden tocar días anteriores) o cambios de stock: refresco liviano.
function soloVentasNuevas(receipts) {
  return Array.isArray(receipts) && receipts.every(r => r && r.receipt_type === "SALE" && !r.cancelled_at);
}

// Refresco liviano del panel: el stock de todos los productos y las ventas de los productos vendidos hoy (lo único que
// cambia con una venta). Mismos cálculos que payloadDashboard; la app lo combina con su última carga completa.
async function payloadLigero(env) {
  const { results: stockRows } = await env.DB.prepare("SELECT sku, stock FROM productos").all();
  const stock = {};
  (stockRows || []).forEach(p => { stock[p.sku] = p.stock; });
  const resumen = await ventasResumenConCache(env);
  const hoyISO = fechaISO();
  const { results: ventasHoyRows } = await env.DB.prepare("SELECT DISTINCT sku FROM ventas WHERE fecha_venta = ?").bind(hoyISO).all();
  const hoyRowsObj = {};
  (ventasHoyRows || []).forEach(r => { hoyRowsObj[r.sku] = 1; });
  const ventasRows = {};
  resumen.forEach(r => {
    if (!hoyRowsObj[r.sku]) return;
    ventasRows[r.sku] = { ref: r.sku, u_all: r.u_all || 0, u7: r.u7 || 0, u14: r.u14 || 0, u30: r.u30 || 0, u90: r.u90 || 0, rev: Math.round(r.rev || 0), prof: Math.round(r.prof || 0) };
  });
  return { ok: true, version: "ligero", ventasHoy: (ventasHoyRows || []).length, stock, ventas: { rows: ventasRows, hoy: { fecha: hoyISO, rows: hoyRowsObj } }, serverTime: new Date().toISOString() };
}

// ============================================================
//  WEBHOOKS DE LOYVERSE (tiempo real → D1)
//  Loyverse envía POST a /webhook/loyverse cuando cambia stock o
//  productos. Esto evita tener que sincronizar el catálogo completo
//  (3.000+ productos) para reflejar un solo cambio.
//
//  IMPORTANTE — pendiente de confirmar contra la documentación
//  actual de Loyverse antes de activar en producción:
//   - nombre exacto del header de firma (se prueban dos variantes
//     comunes: "loyverse-signature" y "x-loyverse-signature")
//   - forma exacta del payload por tipo de evento
//  Recomendado: registrar el webhook, mandar UN evento de prueba,
//  revisar `webhook_eventos`/logs, y ajustar si hace falta antes
//  de confiar en esto para producción.
// ============================================================

// Verifica la clave secreta que va en la URL del webhook (?clave=...). Se usa esto
// en vez de la firma HMAC porque los webhooks creados desde el dashboard de Loyverse
// (a diferencia de los creados vía OAuth 2.0) no envían header de firma.
function claveWebhookValida(env, url) {
  const esperada = env.LOYVERSE_WEBHOOK_SECRET;
  if (!esperada) return true; // sin clave configurada, no se valida (solo para pruebas)
  return url.searchParams.get("clave") === esperada;
}

async function eventoYaProcesado(env, eventId) {
  return !!(await get(env, "SELECT event_id FROM webhook_eventos WHERE event_id = ?", eventId));
}

async function marcarEventoProcesado(env, eventId, tipo) {
  await run(env, "INSERT OR IGNORE INTO webhook_eventos (event_id, tipo, recibido_en) VALUES (?,?,?)", eventId, tipo, fechaHoraDDMMAAAA());
}

// Aplica cambios de stock recibidos por webhook (inventory_levels.update).
// Solo toca `stock`, no vuelve a tocar precio/nombre/etc.
//
// De paso detecta "Recién llegado": si el stock SUBE y ese aumento no lo hizo la
// app (Recibir mercadería, ajuste, etc. ya dejan el valor nuevo escrito en D1
// ANTES de que llegue el eco del webhook — ver sumarStockLoyverse), entonces
// alguien cargó stock directo en Loyverse sin pasar por la app, y por lo tanto
// sin fecha de vencimiento. Se guarda en `llegadas` para que el módulo "Recién
// llegado" lo muestre y se le pueda asignar fecha o ignorar.
async function aplicarCambiosInventario(env, niveles) {
  if (!niveles || !niveles.length) return 0;
  const { storeId } = await obtenerStoreId(env);
  let actualizados = 0;
  for (const nivel of niveles) {
    if (nivel.store_id && nivel.store_id !== storeId) continue; // otra tienda, no nos afecta
    const fila = await get(env, "SELECT sku, nombre, categoria, sold_by_weight, stock FROM productos WHERE variant_id = ?", nivel.variant_id);
    if (!fila) continue; // producto no está en D1 todavía (ej. creado fuera de la app) — un sync completo lo traerá
    const stockAntes = Number(fila.stock) || 0;
    const stockDespues = Number(nivel.in_stock) || 0;
    await run(env, "UPDATE productos SET stock = ? WHERE sku = ?", stockDespues, fila.sku);
    actualizados++;

    if (stockDespues > stockAntes) {
      const aumento = Math.round((stockDespues - stockAntes) * 1000) / 1000;
      const unidad = fila.sold_by_weight ? "kg" : "un";
      const pendiente = await get(env, "SELECT id, aumento FROM llegadas WHERE sku = ? AND estado = 'pendiente'", fila.sku);
      if (pendiente) {
        // Ya había una llegada sin resolver de este mismo producto — se acumula
        // en vez de crear una fila nueva, para no duplicar el aviso.
        await run(env,
          "UPDATE llegadas SET aumento = ?, stock_despues = ?, fecha_deteccion = ? WHERE id = ?",
          Math.round((Number(pendiente.aumento) + aumento) * 1000) / 1000, stockDespues, fechaDDMMAAAA(), pendiente.id);
      } else {
        await run(env,
          `INSERT INTO llegadas (fecha_deteccion, sku, nombre, categoria, unidad, stock_antes, stock_despues, aumento, estado)
           VALUES (?,?,?,?,?,?,?,?,'pendiente')`,
          fechaDDMMAAAA(), fila.sku, fila.nombre, fila.categoria, unidad, stockAntes, stockDespues, aumento);
      }
    }
  }
  return actualizados;
}

// Lista de "llegadas" pendientes (stock que subió directo en Loyverse, sin fecha
// de vencimiento todavía), más nuevas primero por tamaño de aumento.
async function repLlegadasPendientes(env) {
  const { results: rows } = await env.DB.prepare("SELECT * FROM llegadas WHERE estado = 'pendiente' ORDER BY aumento DESC").all();
  return rows.map(r => ({
    filaIndex: r.id, fecha: r.fecha_deteccion, sku: r.sku, nombre: r.nombre, categoria: r.categoria,
    unidad: r.unidad, stockAntes: r.stock_antes, stockDespues: r.stock_despues, aumento: r.aumento
  }));
}

// Le asigna fecha de vencimiento a una llegada: crea el lote en `vencimientos`
// con la cantidad detectada. NO vuelve a tocar el stock en Loyverse — ese stock
// ya está sumado desde que se detectó la llegada.
async function accionAsignarLlegada(env, payload) {
  payload = payload || {};
  const fi = Number(payload.filaIndex);
  if (!fi) throw new Error("Falta filaIndex");
  const row = await get(env, "SELECT * FROM llegadas WHERE id = ?", fi);
  if (!row) throw new Error("Llegada no encontrada");
  if (row.estado !== "pendiente") throw new Error("Esta llegada ya fue resuelta");

  const fechaTxt = String(payload.fechaVencimiento || "").trim();
  if (!fechaTxt || !parseFechaDDMMAAAA(fechaTxt)) throw new Error("Fecha de vencimiento inválida (usa DD/MM/AAAA)");

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", row.sku);
  const tablaVidaUtil = await getVidaUtilTabla(env);
  const calc = await calcularLote(env, { categoria: row.categoria, fechaVencimiento: fechaTxt }, it, null, tablaVidaUtil);

  const insertRes = await run(env,
    `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, precio_recomendado, costo_usado, costo_origen, fecha_revision, revisado_por)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    row.fecha_deteccion, row.sku, row.nombre, row.categoria, row.unidad, "", row.aumento, fechaTxt,
    calc.estado, calc.prioridad, calc.accion, calc.precioRecomendado || null, calc.costoUsado || null, calc.costoOrigen, "", "");

  await run(env, "UPDATE llegadas SET estado='asignado', fecha_vencimiento_asignada=?, fecha_resolucion=? WHERE id=?",
    fechaTxt, fechaDDMMAAAA(), fi);

  return { ok: true, filaIndex: fi, loteId: insertRes.meta.last_row_id };
}

// Descarta una llegada sin asignarle fecha (ej. producto que no requiere control
// de vencimiento). No toca stock ni crea lote.
async function accionIgnorarLlegada(env, payload) {
  payload = payload || {};
  const fi = Number(payload.filaIndex);
  if (!fi) throw new Error("Falta filaIndex");
  const row = await get(env, "SELECT id, estado FROM llegadas WHERE id = ?", fi);
  if (!row) throw new Error("Llegada no encontrada");
  if (row.estado !== "pendiente") throw new Error("Esta llegada ya fue resuelta");
  await run(env, "UPDATE llegadas SET estado='ignorado', fecha_resolucion=? WHERE id=?", fechaDDMMAAAA(), fi);
  return { ok: true, filaIndex: fi };
}

// ============================================================
//  CLASIFICACIÓN ABC + PRECIO SUGERIDO
//  Participación de cada producto en las ventas de los últimos N días
//  (cortes 80/95/100: A = primer 80% acumulado, B = hasta 95%, C = resto).
//  Argomedo455 solo guarda CANTIDAD vendida por línea (no el monto — a
//  diferencia de Marín, que agrega venta en pesos en `ventas_diarias`),
//  así que la venta en pesos se aproxima con cantidad × precio ACTUAL
//  del producto. No es exacto si el precio cambió a mitad del período,
//  pero alcanza para priorizar qué productos mueven más plata.
// ============================================================
async function calcularABC(env, periodoDias) {
  const dias = Number(periodoDias) || 30;
  const desde = fechaISO(new Date(Date.now() - dias * 86400000));

  // Ingreso real por línea (portado de Marín 376): usa `ventas.venta`, el monto real
  // del recibo en el momento de la venta (ver aplicarVentas) — no `cantidad * precio
  // actual`, que distorsiona la clasificación de cualquier producto cuyo precio haya
  // cambiado desde que se vendió (promociones, ajustes de precio, etc). Antes de la
  // Fase 1 la tabla `ventas` no guardaba `venta`, así que las filas de esa época quedan
  // en 0 (no hay backfill) — para esas se usa `cantidad * precio actual` como respaldo,
  // igual que antes, en vez de perder esas ventas de la clasificación por completo.
  const { results: rows } = await env.DB.prepare(
    `SELECT v.sku AS sku, SUM(CASE WHEN v.venta != 0 THEN v.venta ELSE v.cantidad * p.precio END) AS venta_total
     FROM ventas v JOIN productos p ON p.sku = v.sku
     WHERE v.fecha_venta >= ?
     GROUP BY v.sku
     HAVING venta_total > 0
     ORDER BY venta_total DESC`
  ).bind(desde).all();

  await run(env, "DELETE FROM clasificacion_abc");
  const totalGeneral = rows.reduce((s, r) => s + (Number(r.venta_total) || 0), 0);
  if (totalGeneral <= 0) return { clasificados: 0, periodo_dias: dias };

  const CORTE_A = 0.80, CORTE_B = 0.95;
  let acumulado = 0;
  const registros = rows.map(r => {
    const venta = Number(r.venta_total) || 0;
    acumulado += venta;
    const pctAcum = acumulado / totalGeneral;
    const clase = pctAcum <= CORTE_A ? "A" : (pctAcum <= CORTE_B ? "B" : "C");
    return { sku: r.sku, venta_total: venta, pct_participacion: venta / totalGeneral, pct_acumulado: pctAcum, clase };
  });

  const calculadoEn = fechaHoraDDMMAAAA();
  const stmts = registros.map(r => env.DB.prepare(
    `INSERT INTO clasificacion_abc (sku, venta_total, pct_participacion, pct_acumulado, clase, periodo_dias, calculado_en)
     VALUES (?,?,?,?,?,?,?)`
  ).bind(r.sku, r.venta_total, r.pct_participacion, r.pct_acumulado, r.clase, dias, calculadoEn));
  await batchRun(env, stmts);

  return { clasificados: registros.length, periodo_dias: dias };
}

async function repABC(env) {
  const { results } = await env.DB.prepare("SELECT sku, clase, pct_participacion, venta_total FROM clasificacion_abc ORDER BY pct_acumulado ASC").all();
  return results;
}

// Redondeo psicológico: sube al .90 o .50 más cercano por arriba, preservando
// la unidad de mil (nunca baja el precio calculado).
function redondearPsicologico(precio) {
  if (!precio || precio <= 0) return 0;
  const base = Math.floor(precio / 100) * 100;
  const candidatos = [base - 100 + 90, base - 100 + 50, base + 90, base + 50, base + 100 + 90];
  const elegido = candidatos.find(c => c >= precio);
  return elegido != null ? elegido : (Math.ceil(precio / 10) * 10 + 90);
}

// Margen sugerido por clase — retail minimarket, margen sobre venta (mismo
// criterio que Marín).
const MARGEN_SUGERIDO_ABC = {
  A: { min: 0.25, max: 0.35 },
  B: { min: 0.30, max: 0.40 },
  C: { min: 0.40, max: 0.50 }
};

// Calcula el precio sugerido para un SKU según su clase ABC + margen deseado.
// No escribe nada — el frontend siempre confirma antes de aplicar.
async function accionSugerirPrecioABC(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("SKU no encontrado: " + sku);

  const clasif = await get(env, "SELECT * FROM clasificacion_abc WHERE sku = ?", sku);
  const clase = clasif ? clasif.clase : null;
  const rango = clase ? MARGEN_SUGERIDO_ABC[clase] : null;

  const margen = payload.margen != null && payload.margen !== ""
    ? Number(payload.margen)
    : (rango ? (rango.min + rango.max) / 2 : 0.30);
  if (isNaN(margen) || margen <= 0 || margen >= 1) throw new Error("Margen inválido (debe ser 0-1, ej. 0.30)");

  const costo = Number(it.costo || 0);
  const precioCalculado = costo > 0 ? costo / (1 - margen) : 0;
  const precioPsicologico = redondearPsicologico(precioCalculado);

  return {
    sku, nombre: it.nombre, costo, clase,
    pct_participacion: clasif ? clasif.pct_participacion : null,
    margen_usado: margen, margen_rango_sugerido: rango,
    precio_calculado: Math.round(precioCalculado), precio_psicologico: precioPsicologico,
    precio_actual: it.precio
  };
}

// Aplica el precio sugerido: reutiliza accionEditarProducto (misma auditoría +
// sincronización con Loyverse), no duplica la escritura de precio.
async function accionAplicarPrecioABC(env, payload) {
  const sugerencia = await accionSugerirPrecioABC(env, payload);
  const precioFinal = (payload && payload.usar_psicologico === false) ? sugerencia.precio_calculado : sugerencia.precio_psicologico;
  await accionEditarProducto(env, { sku: sugerencia.sku, precio: precioFinal, responsable: (payload && payload.responsable) || "ABC" });
  return Object.assign({}, sugerencia, { precio_aplicado: precioFinal });
}

// ============================================================
//  PRODUCTOS SIN COSTO — productos con seguimiento de inventario activo
//  pero sin costo cargado en Loyverse (bloquea mermas exactas, reportes
//  de utilidad, y el precio sugerido ABC de arriba).
// ============================================================
async function repSinCosto(env) {
  const { results } = await env.DB.prepare(
    "SELECT sku, nombre, categoria, sold_by_weight FROM productos WHERE track_stock = 1 AND (costo IS NULL OR costo = 0)"
  ).all();
  const items = results.map(r => ({ sku: r.sku, nombre: r.nombre, categoria: r.categoria || "SIN CATEGORÍA", peso: !!r.sold_by_weight }));
  items.sort((a, b) => (b.peso - a.peso) || String(a.nombre).localeCompare(String(b.nombre)));
  return { total: items.length, porPeso: items.filter(x => x.peso).length, items };
}

// ============================================================
//  CONFIG CATEGORÍAS — categorías marcadas para gestionarse por "cambio
//  con proveedor" al vencer, en vez de descuento/merma (ej. productos en
//  consignación). Informativo: se muestra como aviso en Vencimientos,
//  no cambia el flujo manual de estados ya en producción.
// ============================================================
async function repCategoriasCambio(env) {
  const { results } = await env.DB.prepare("SELECT categoria FROM config_categorias WHERE tipo = 'cambio' ORDER BY categoria").all();
  return results.map(r => r.categoria);
}

async function accionConfigCategoriaCambio(env, payload) {
  payload = payload || {};
  const categoria = String(payload.categoria || "").trim();
  if (!categoria) throw new Error("Falta la categoría");
  if (payload.activo) {
    await run(env, "INSERT INTO config_categorias (categoria, tipo) VALUES (?, 'cambio') ON CONFLICT(categoria) DO UPDATE SET tipo='cambio'", categoria);
  } else {
    await run(env, "DELETE FROM config_categorias WHERE categoria = ?", categoria);
  }
  return { categoria, activo: !!payload.activo };
}

// Costo total de mermas por "consumo_interno" (ej. la familia dueña consume
// stock) agrupado por categoría, en los últimos N días — usa la tabla
// `mermas` que ya existe (Módulo Mermas), no crea nada nuevo.
async function repConsumoCategoria(env, dias) {
  const diasNum = Number(dias) || 30;
  const { results } = await env.DB.prepare("SELECT categoria, fecha, costo_total FROM mermas WHERE motivo = 'consumo_interno'").all();
  const corte = Date.now() - diasNum * 86400000;
  const cats = {};
  results.forEach(r => {
    const f = parseFechaDDMMAAAA(r.fecha);
    if (!f || f.getTime() < corte) return;
    const cat = r.categoria || "SIN CATEGORÍA";
    cats[cat] = (cats[cat] || 0) + (Number(r.costo_total) || 0);
  });
  const arr = Object.keys(cats).map(c => ({ categoria: c, total: Math.round(cats[c]) })).sort((a, b) => b.total - a.total);
  const total = arr.reduce((s, x) => s + x.total, 0);
  return { total, dias: diasNum, categorias: arr };
}

// ============================================================
//  GRÁFICOS "VENTAS POR DÍA" / "MERMAS POR DÍA" + DIAGNÓSTICOS (portado de Marín 376,
//  Fase 2) — devuelven filas crudas; agrupar/filtrar por sector/proveedor/mes/motivo es
//  trabajo del frontend, no del servidor.
// ============================================================

// Filas crudas de ventas para el gráfico "Ventas por día". A diferencia de Marín (que
// tiene una tabla rodante `ventas_diarias` de 90 días + un espejo permanente
// `ventas_diarias_historico` para esto), Los Cumpas ya tiene una única tabla `ventas`
// permanente y nunca purgada — se lee directo de ahí, sin crear nada nuevo.
async function repVentasSeries(env, desdeParam, hastaParam, diasParam) {
  const hasta = /^\d{4}-\d{2}-\d{2}$/.test(hastaParam || "") ? hastaParam : fechaISO();
  let desde = /^\d{4}-\d{2}-\d{2}$/.test(desdeParam || "") ? desdeParam : null;
  if (!desde) {
    const dias = Math.min(400, Math.max(7, Number(diasParam) || 90));
    desde = new Date(new Date(hasta + "T00:00:00Z").getTime() - dias * 86400000).toISOString().slice(0, 10);
  }
  const { results } = await env.DB.prepare(
    `SELECT v.fecha_venta AS fecha, v.sku, v.cantidad AS unidades, p.nombre,
            p.sector, COALESCE(pr.nombre, p.proveedor) AS proveedor
     FROM ventas v
     JOIN productos p ON p.sku = v.sku
     LEFT JOIN proveedores pr ON pr.id = p.proveedor_id
     WHERE v.fecha_venta >= ? AND v.fecha_venta <= ?
     ORDER BY v.fecha_venta`
  ).bind(desde, hasta).all();
  return { desde, hasta, filas: results };
}

// Filas crudas de mermas para el gráfico "Mermas por día".
async function repMermasSeries(env, diasParam) {
  const dias = Math.min(400, Math.max(7, Number(diasParam) || 180));
  const { results } = await env.DB.prepare(
    "SELECT fecha, sku, producto, categoria, cantidad, costo_total, motivo FROM mermas ORDER BY id DESC LIMIT 5000"
  ).all();
  const corte = Date.now() - dias * 86400000;
  const filas = [];
  for (const r of results) {
    const f = parseFechaDDMMAAAA(r.fecha);
    if (!f || f.getTime() < corte) continue;
    filas.push({ fecha: r.fecha, sku: r.sku, nombre: r.producto, categoria: r.categoria, cantidad: r.cantidad, costoTotal: r.costo_total, motivo: r.motivo });
  }
  return { dias, filas };
}

// Diagnóstico de solo lectura para "Gestionar proveedores" — qué tablas dependen de
// `proveedores` (por FK real, no por nombre TEXT) y detecta proveedores duplicados por
// nombre. Adaptado al modelo de Los Cumpas: la tabla de proveedores "extra" real es
// `producto_proveedor_extra` (equivalente a `producto_proveedor_id` de Marín) — el
// proveedor PRINCIPAL de un producto sigue viviendo en `productos.proveedor` (TEXT),
// que este diagnóstico no puede rastrear por FK porque no lo es.
// GET /?action=migrar_mayusculas — de una sola vez, idempotente: pasa a mayúscula todos los
// nombres de proveedores/sectores ya existentes (y el texto copiado en productos.proveedor/
// productos.sector), fusionando filas que queden con el mismo nombre al convertir (ej. si
// "Bebidas" y "BEBIDAS" coexisten, gana la de id más chico y la otra se borra después de
// mover sus productos). Sin esto, los proveedores/sectores creados antes de forzar mayúscula
// en el frontend quedarían mezclados para siempre con los nuevos.
async function migrarMayusculas(env) {
  const resumen = { proveedoresFusionados: [], sectoresFusionados: [], sectoresPersonalizadosFusionados: [], productosProveedorActualizados: 0, productosSectorActualizados: 0 };

  const { results: provs } = await env.DB.prepare("SELECT id, nombre FROM proveedores").all();
  const porMayusProv = {};
  provs.forEach(p => { const up = p.nombre.toUpperCase(); (porMayusProv[up] = porMayusProv[up] || []).push(p); });
  for (const up of Object.keys(porMayusProv)) {
    const grupo = porMayusProv[up].sort((a, b) => a.id - b.id);
    const ganador = grupo[0];
    for (const perdedor of grupo.slice(1)) {
      await run(env, "UPDATE productos SET proveedor_id = ? WHERE proveedor_id = ?", ganador.id, perdedor.id);
      await run(env, "UPDATE OR IGNORE producto_proveedor_extra SET proveedor_id = ? WHERE proveedor_id = ?", ganador.id, perdedor.id);
      await run(env, "DELETE FROM producto_proveedor_extra WHERE proveedor_id = ?", perdedor.id);
      await run(env, "DELETE FROM proveedores WHERE id = ?", perdedor.id);
      resumen.proveedoresFusionados.push({ ganador: up, perdedorId: perdedor.id, perdedorNombre: perdedor.nombre });
    }
    if (ganador.nombre !== up) await run(env, "UPDATE proveedores SET nombre = ? WHERE id = ?", up, ganador.id);
  }

  const { meta: metaProdProv } = await run(env, "UPDATE productos SET proveedor = UPPER(proveedor) WHERE proveedor IS NOT NULL AND proveedor != UPPER(proveedor)");
  resumen.productosProveedorActualizados = (metaProdProv && metaProdProv.changes) || 0;

  const { results: secs } = await env.DB.prepare("SELECT id, nombre FROM sectores").all();
  const porMayusSec = {};
  secs.forEach(s => { const up = s.nombre.toUpperCase(); (porMayusSec[up] = porMayusSec[up] || []).push(s); });
  for (const up of Object.keys(porMayusSec)) {
    const grupo = porMayusSec[up].sort((a, b) => a.id - b.id);
    const ganador = grupo[0];
    for (const perdedor of grupo.slice(1)) {
      await run(env, "DELETE FROM sectores WHERE id = ?", perdedor.id);
      resumen.sectoresFusionados.push({ ganador: up, perdedorId: perdedor.id, perdedorNombre: perdedor.nombre });
    }
    if (ganador.nombre !== up) await run(env, "UPDATE sectores SET nombre = ? WHERE id = ?", up, ganador.id);
  }

  let secsPers = [];
  try { ({ results: secsPers } = await env.DB.prepare("SELECT nombre FROM sectores_personalizados").all()); } catch (e) { /* sin filas todavía */ }
  const vistos = new Set();
  for (const s of secsPers) {
    const up = s.nombre.toUpperCase();
    if (vistos.has(up)) {
      await run(env, "DELETE FROM sectores_personalizados WHERE nombre = ?", s.nombre);
      resumen.sectoresPersonalizadosFusionados.push({ ganador: up, perdedorNombre: s.nombre });
      continue;
    }
    vistos.add(up);
    if (s.nombre !== up) await run(env, "UPDATE sectores_personalizados SET nombre = ? WHERE nombre = ?", up, s.nombre);
  }

  const { meta: metaProdSec } = await run(env, "UPDATE productos SET sector = UPPER(sector) WHERE sector IS NOT NULL AND sector != UPPER(sector)");
  resumen.productosSectorActualizados = (metaProdSec && metaProdSec.changes) || 0;

  return resumen;
}

async function repDiagProveedores(env, nombreFiltro) {
  const { results: tablas } = await env.DB.prepare(
    "SELECT name, sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL " +
    "AND (sql LIKE '%REFERENCES proveedores%' OR sql LIKE '%REFERENCES `proveedores`%')"
  ).all();
  const candidatos = nombreFiltro
    ? (await env.DB.prepare("SELECT id, nombre FROM proveedores WHERE nombre LIKE ?").bind("%" + nombreFiltro + "%").all()).results
    : [];
  const conteos = {};
  for (const t of tablas) {
    for (const c of candidatos) {
      try {
        const row = await get(env, `SELECT COUNT(*) as n FROM ${t.name} WHERE proveedor_id = ?`, c.id);
        conteos[t.name + "#" + c.id] = row ? row.n : 0;
      } catch (e) { conteos[t.name + "#" + c.id] = "error: " + e.message; }
    }
  }
  const { results: duplicados } = await env.DB.prepare(
    "SELECT nombre, COUNT(*) as n, GROUP_CONCAT(id) as ids FROM proveedores GROUP BY nombre HAVING COUNT(*) > 1"
  ).all();
  // Texto EXACTO (case-sensitive) guardado en productos.proveedor que se parece al nombre
  // buscado — LIKE de SQLite es case-insensitive para ASCII, así que esto agrupa variantes
  // como "ANDINA"/"Andina"/"andina" por separado y expone si no coinciden letra por letra
  // con proveedores.nombre, que es justo lo que el frontend compara con === (case-sensitive).
  const textoProductos = nombreFiltro
    ? (await env.DB.prepare(
        "SELECT proveedor, COUNT(*) as n FROM productos WHERE proveedor LIKE ? GROUP BY proveedor"
      ).bind("%" + nombreFiltro + "%").all()).results
    : [];
  return { tablasConFkProveedores: tablas, candidatos, conteos, proveedoresDuplicados: duplicados, productosProveedorTexto: textoProductos };
}

// Productos que recibieron mercadería (auditoria.accion='recepcion_stock') en las
// últimas 2 semanas y HOY siguen con stock negativo — casos candidatos a haber
// perdido una venta concurrente (Loyverse) durante la recepción.
function _parseFechaHoraTextoAuditoria(s) {
  const m = /^(\d{1,2})\/(\d{1,2})\/(\d{4})(?:\s+(\d{1,2}):(\d{2}))?/.exec(String(s || "").trim());
  if (!m) return null;
  return new Date(+m[3], +m[2] - 1, +m[1], +(m[4] || 0), +(m[5] || 0));
}
// ---------- Bonificados (mercadería regalada por el proveedor) ----------
// Se guardan aparte: el stock se suma normal en Loyverse, pero el costo/precio del producto no se toca.
let _tablaBonificadosOk = false;
async function asegurarTablaBonificados(env) {
  if (_tablaBonificadosOk) return;
  await run(env, `CREATE TABLE IF NOT EXISTS bonificados (
    id INTEGER PRIMARY KEY AUTOINCREMENT, fecha TEXT, fecha_iso TEXT, sku TEXT, producto TEXT,
    proveedor TEXT, unidades REAL, costo_unit REAL, valor REAL, vencimientos_id INTEGER, responsable TEXT)`);
  await run(env, "CREATE INDEX IF NOT EXISTS idx_bonificados_fecha ON bonificados(fecha_iso)");
  _tablaBonificadosOk = true;
}
async function _qBonif(env, sql, ...params) {
  const st = params.length ? env.DB.prepare(sql).bind(...params) : env.DB.prepare(sql);
  return (await st.all()).results || [];
}
// Ranking de proveedores por mercadería bonificada en los últimos N días. "compras" = lo recibido (no
// bonificado) valorizado al costo actual de cada producto, agrupado por su proveedor; base del % (aproximado).
async function repBonificados(env, diasParam) {
  await asegurarTablaBonificados(env);
  const dias = Math.min(Math.max(Number(diasParam) || 90, 7), 730);
  const desde = fechaISO(new Date(Date.now() - dias * 86400000));
  const filas = await _qBonif(env, "SELECT id, fecha, fecha_iso, sku, producto, proveedor, unidades, costo_unit, valor FROM bonificados WHERE fecha_iso >= ? ORDER BY fecha_iso DESC, id DESC", desde);
  const rec = await _qBonif(env, "SELECT a.fecha, a.cantidad, a.motivo, COALESCE(NULLIF(p.proveedor,''), p.categoria) AS prov, p.costo FROM auditoria a JOIN productos p ON p.sku = a.sku WHERE a.accion = 'recepcion_stock' AND a.cantidad > 0 ORDER BY a.id DESC LIMIT 6000");
  const compras = {};
  rec.forEach(r => {
    const m = /^(\d{2})\/(\d{2})\/(\d{4})/.exec(String(r.fecha || ""));
    if (!m || (m[3] + "-" + m[2] + "-" + m[1]) < desde) return;
    if (String(r.motivo || "").startsWith("Recepción BONIFICADA")) return;   // lo regalado no cuenta como compra
    compras[r.prov] = (compras[r.prov] || 0) + (Number(r.cantidad) || 0) * (Number(r.costo) || 0);
  });
  const por = {};
  filas.forEach(f => {
    const k = f.proveedor || "Sin proveedor";
    const o = por[k] || (por[k] = { proveedor: k, unidades: 0, valor: 0, veces: 0, ultima: f.fecha });
    o.unidades += Number(f.unidades) || 0; o.valor += Number(f.valor) || 0; o.veces++;
  });
  const proveedores = Object.values(por).map(o => {
    const c = compras[o.proveedor] || 0;
    return { ...o, valor: Math.round(o.valor), compras: Math.round(c), pct: c > 0 ? Math.round(o.valor / c * 1000) / 10 : null };
  }).sort((a, b) => b.valor - a.valor);
  return { dias, proveedores, detalle: filas.slice(0, 150), totalUnidades: filas.reduce((t, f) => t + (Number(f.unidades) || 0), 0), totalValor: Math.round(filas.reduce((t, f) => t + (Number(f.valor) || 0), 0)) };
}

async function repRecepcionesNegativas(env) {
  const { results: rows } = await env.DB.prepare(
    "SELECT sku, fecha, motivo FROM auditoria WHERE accion = 'recepcion_stock' ORDER BY id DESC LIMIT 2000"
  ).all();
  const corte = new Date(Date.now() - 14 * 86400000);
  const porSku = {};
  for (const r of rows) {
    const f = _parseFechaHoraTextoAuditoria(r.fecha);
    if (!f || f < corte) continue;
    if (porSku[r.sku] && porSku[r.sku].fechaObj >= f) continue;
    const m = /\+([\d.]+)/.exec(r.motivo || "");
    porSku[r.sku] = { fecha: r.fecha, fechaObj: f, unidadesRecibidas: m ? Number(m[1]) : null };
  }
  if (!Object.keys(porSku).length) return [];
  const { results: productos } = await env.DB.prepare(
    "SELECT sku, nombre, categoria, stock FROM productos WHERE track_stock = 1 AND stock < 0"
  ).all();
  const out = productos.filter(p => porSku[p.sku]).map(p => ({
    sku: p.sku, nombre: p.nombre, categoria: p.categoria, stock: p.stock,
    ultimaRecepcion: porSku[p.sku].fecha, unidadesRecibidas: porSku[p.sku].unidadesRecibidas
  }));
  out.sort((a, b) => a.stock - b.stock);
  return out;
}

// Todos los movimientos de auditoría de una fecha (AAAA-MM-DD, formato de <input type=date>)
// — reusa `auditoria`, mismo origen que Historial de mermas.
async function repMovimientosDia(env, fechaISOParam) {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(fechaISOParam || "").trim());
  if (!m) return { fecha: fechaISOParam || "", total: 0, items: [] };
  const patron = m[3] + "/" + m[2] + "/" + m[1] + "%";
  const { results: rows } = await env.DB.prepare("SELECT * FROM auditoria WHERE fecha LIKE ? ORDER BY id DESC").bind(patron).all();
  const items = rows.map(r => ({
    filaIndex: r.id, fecha: r.fecha, accion: r.accion, sku: r.sku, nombre: r.producto,
    categoria: r.categoria, stock: r.stock, cantidad: r.cantidad, motivo: r.motivo,
    responsable: r.responsable
  }));
  return { fecha: fechaISOParam, total: items.length, items };
}

// Borra un movimiento de RECEPCIÓN duplicado (auditoria.accion='recepcion_stock') y
// revierte el stock sumado. Solo reversible si la fila tiene `cantidad` guardada
// (columna agregada en esta misma fase — filas de antes de la migración quedan con
// cantidad=NULL y no se pueden revertir automáticamente).
async function accionEliminarMovimientoStock(env, payload) {
  const id = Number((payload && payload.id) || 0);
  if (!id) throw new Error("Falta el identificador del movimiento");
  const row = await get(env, "SELECT * FROM auditoria WHERE id = ?", id);
  if (!row) throw new Error("Movimiento no encontrado");
  if (row.accion !== "recepcion_stock") throw new Error("Solo se pueden eliminar movimientos de recepción");
  if (row.cantidad == null) throw new Error("Este movimiento es muy antiguo y no guardó la cantidad — no se puede revertir automáticamente");

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", row.sku);
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + row.sku);

  let avisoStock, nuevoStock = null;
  try {
    const res = await sumarStockLoyverse(env, it, -row.cantidad);
    if (res && res.ok) {
      nuevoStock = res.despues;
    } else if (res) {
      avisoStock = "⚠️ No se pudo revertir el stock en Loyverse (" + (res.motivo || "") + "). Revísalo a mano.";
    }
  } catch (e) {
    avisoStock = "⚠️ No se pudo revertir el stock en Loyverse. Revísalo a mano.";
  }

  // Si era un CAMBIO con proveedor: los pendientes que cerró vuelven a Pendientes y se quita el lote del producto repuesto.
  let reabiertos = 0;
  if (row.cambio_cierra) {
    try {
      const c = JSON.parse(row.cambio_cierra) || {};
      for (const x of (c.cerrados || [])) {
        await run(env, "UPDATE vencimientos SET estado='Retirado', motivo_cierre=NULL, fecha_revision=NULL, revisado_por=NULL, cantidad=? WHERE id=?", Number(x.cantidad) || 0, Number(x.id));
        reabiertos++;
      }
      if (c.loteNuevo) await run(env, "DELETE FROM vencimientos WHERE id = ?", Number(c.loteNuevo));
    } catch (e) { await logMsg(env, "⚠️ No se pudieron reabrir los pendientes del cambio eliminado (" + row.producto + "): " + e.message); }
  }
  await run(env, "DELETE FROM auditoria WHERE id = ?", id);

  const out = { sku: row.sku, nombre: row.producto, cantidad: row.cantidad, nuevoStock };
  if (reabiertos) out.pendientesReabiertos = reabiertos;
  if (avisoStock) out.avisoStock = avisoStock;
  return out;
}

// "Finalizar como incompleto" — un pedido confirmado ('confirmado') cuyos productos NO
// llegaron pasa a 'incompleto', lo que para el resto de la app (chip "Ya pedido a X")
// equivale a "ya no pendiente": el producto vuelve a estar disponible para pedirse de
// nuevo. NO es un DELETE (conserva el historial de qué se pidió y no llegó) y no toca
// filas ya en 'recibido' (la cantidad recibida no decide si un artículo "cuenta").
async function accionFinalizarPedidoIncompleto(env, payload) {
  payload = payload || {};
  const skus = Array.isArray(payload.skus) ? [...new Set(payload.skus.map(s => String(s)).filter(Boolean))] : [];
  if (!skus.length) throw new Error("No hay productos para finalizar como incompleto");
  const placeholders = skus.map(() => "?").join(",");
  const res = await run(env,
    `UPDATE pedidos_pendientes SET estado = 'incompleto' WHERE estado = 'confirmado' AND sku IN (${placeholders})`,
    ...skus);
  const cambiados = (res && res.meta && res.meta.changes) || 0;
  return { cambiados, skus };
}

// ============================================================
//  RIESGO DE QUIEBRE — productos de alta rotación (clase ABC A o B, ver
//  módulo Precio sugerido) con cobertura urgente o sin stock, excluyendo
//  los marcados a mano. Mismo criterio que ya usa Armar pedido
//  (apEstadoDe: stock<=0 o cobertura<3 días) — el frontend calcula esto
//  directo desde DB.items sin llamar al backend; acá solo se recalcula
//  para el aviso automático del cron (scheduled), que no tiene DB.items.
// ============================================================
async function repRiesgoExcluidos(env) {
  const { results } = await env.DB.prepare("SELECT sku FROM riesgo_excluidos").all();
  return results.map(r => r.sku);
}

async function accionRiesgoExcluir(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  if (payload.excluido) {
    await run(env, "INSERT OR IGNORE INTO riesgo_excluidos (sku, agregado_en) VALUES (?, ?)", sku, fechaHoraDDMMAAAA());
  } else {
    await run(env, "DELETE FROM riesgo_excluidos WHERE sku = ?", sku);
  }
  return { sku, excluido: !!payload.excluido };
}

// ============================================================
//  FAVORITOS (Armar pedido) — mismo mecanismo que riesgo_excluidos:
//  set de SKUs marcados a mano, persistido en D1.
// ============================================================
async function repFavoritos(env) {
  const { results } = await env.DB.prepare("SELECT sku FROM favoritos").all();
  return results.map(r => r.sku);
}

async function accionFavorito(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  if (payload.favorito) {
    await run(env, "INSERT OR IGNORE INTO favoritos (sku, agregado_en) VALUES (?, ?)", sku, fechaHoraDDMMAAAA());
  } else {
    await run(env, "DELETE FROM favoritos WHERE sku = ?", sku);
  }
  return { sku, favorito: !!payload.favorito };
}

async function calcularRiesgoQuiebre(env) {
  const { results: productos } = await env.DB.prepare(
    "SELECT sku, nombre, stock FROM productos WHERE track_stock = 1"
  ).all();
  const { results: abcRows } = await env.DB.prepare("SELECT sku, clase FROM clasificacion_abc WHERE clase IN ('A','B')").all();
  const claseBySku = {}; abcRows.forEach(r => { claseBySku[r.sku] = r.clase; });
  const excluidos = new Set(await repRiesgoExcluidos(env));
  const v30 = await ventasPorSku(env, 30);

  const riesgo = [];
  for (const p of productos) {
    if (!claseBySku[p.sku] || excluidos.has(p.sku)) continue;
    const rate = (v30[p.sku] || 0) / 30;
    const stock = Number(p.stock) || 0;
    const cobertura = rate > 0 ? stock / rate : (stock > 0 ? Infinity : 0);
    const enRiesgo = stock <= 0 || (rate > 0 && cobertura < 3);
    if (enRiesgo) riesgo.push({ sku: p.sku, nombre: p.nombre, clase: claseBySku[p.sku] });
  }
  return riesgo;
}

// Llamado desde scheduled() (mismo cron de las 8:00/15:00) — reutiliza el
// espacio ya reservado para esto ("cuando exista la clasificación ABC").
async function chequearYNotificarRiesgoQuiebre(env) {
  const riesgo = await calcularRiesgoQuiebre(env);
  if (!riesgo.length) { await logMsg(env, "✓ Riesgo de quiebre: nada urgente, no se envía notificación"); return; }

  const titulo = "📉 " + riesgo.length + " producto" + (riesgo.length === 1 ? "" : "s") + " en riesgo de quiebre";
  const primeros = riesgo.slice(0, 3).map(r => r.nombre).join(", ");
  const cuerpo = primeros + (riesgo.length > 3 ? " y " + (riesgo.length - 3) + " más" : "") + " · alta rotación, sin stock o cobertura crítica";

  const resultado = await webPushEnviarATodos(env, titulo, cuerpo, "./");
  await logMsg(env, "🔔 Riesgo de quiebre: " + riesgo.length + " productos · push enviados a " +
    resultado.enviados + "/" + resultado.total + " celulares" + (resultado.expiradas ? " (" + resultado.expiradas + " expiradas, eliminadas)" : ""));
}

// Aplica ventas recibidas por webhook (receipts.update): guarda una fila por
// sku vendido en `ventas`, para poder calcular v7/v14 (ventas de los últimos
// 7/14 días) sin volver a golpear la API de Loyverse en cada carga del catálogo.
// Se ignoran recibos anulados. Las devoluciones (REFUND) restan cantidad.
async function aplicarVentas(env, receipts) {
  if (!receipts || !receipts.length) return 0;
  let procesados = 0;
  // Solo se escribe lo que cambió: esta función se vuelve a llamar con los recibos de las últimas 24 h en cada
  // sincronización y en cada respaldo, y antes reescribía todas las líneas de todos esos recibos cada vez
  // (miles de filas escritas de D1 al día). Además se recuerda variant_id → sku durante la llamada.
  const skuPorVariante = new Map();
  for (const r of receipts) {
    if (r.cancelled_at) continue; // recibo anulado, no cuenta como venta
    if (!r.line_items || !r.line_items.length) continue;
    const receiptId = String(r.receipt_number || r.id || "");
    if (!receiptId) continue;
    const fechaVenta = fechaISO(new Date(r.receipt_date || r.created_at || Date.now()));
    const signo = r.receipt_type === "REFUND" ? -1 : 1;

    // Suma por sku dentro del mismo recibo (un producto puede aparecer en más de
    // una línea si se vendió con distinto precio/descuento). venta/utilidad usan los
    // mismos campos del recibo de Loyverse que ya usa Marín 376 (total_money,
    // gross_total_money, cost_total) — antes esta tabla solo guardaba cantidad.
    const porSku = {};
    for (const li of r.line_items) {
      let skuLinea = skuPorVariante.get(li.variant_id);
      if (skuLinea === undefined) {
        const filaP = await get(env, "SELECT sku FROM productos WHERE variant_id = ?", li.variant_id);
        skuLinea = filaP ? filaP.sku : null;
        skuPorVariante.set(li.variant_id, skuLinea);
      }
      const fila = skuLinea ? { sku: skuLinea } : null;
      if (!fila) continue; // producto no está en D1 todavía
      const acc = porSku[fila.sku] || (porSku[fila.sku] = { cantidad: 0, venta: 0, utilidad: 0 });
      acc.cantidad += signo * (Number(li.quantity) || 0);
      acc.venta += signo * (Number(li.total_money) || 0);
      acc.utilidad += signo * ((Number(li.gross_total_money) || Number(li.total_money) || 0) - (Number(li.cost_total) || 0));
    }
    const yaGuardadas = {};
    ((await env.DB.prepare("SELECT sku, cantidad, fecha_venta, venta, utilidad FROM ventas WHERE receipt_id = ?").bind(receiptId).all()).results || [])
      .forEach(x => { yaGuardadas[x.sku] = x; });
    for (const sku of Object.keys(porSku)) {
      const acc = porSku[sku];
      const ex = yaGuardadas[sku];
      if (ex && Number(ex.cantidad) === acc.cantidad && String(ex.fecha_venta) === String(fechaVenta) &&
          Number(ex.venta) === acc.venta && Number(ex.utilidad) === acc.utilidad) { procesados++; continue; }
      await run(env,
        `INSERT INTO ventas (receipt_id, sku, cantidad, fecha_venta, venta, utilidad) VALUES (?,?,?,?,?,?)
         ON CONFLICT(receipt_id, sku) DO UPDATE SET cantidad = excluded.cantidad, fecha_venta = excluded.fecha_venta,
           venta = excluded.venta, utilidad = excluded.utilidad`,
        receiptId, sku, acc.cantidad, fechaVenta, acc.venta, acc.utilidad);
      procesados++;
    }
  }
  return procesados;
}

// ============================================================
//  FIADOS (cuentas por cobrar) — mismo método que Marín 376.
//
//  Loyverse no soporta fiados nativamente. Se detecta un receipt fiado por su método de pago
//  (guardado en `config` bajo la clave fiados_payment_type_nombre, comparado sin distinguir
//  mayúsculas) al llegar por el webhook receipts.update, en el mismo punto donde Los Cumpas ya
//  procesa las ventas (procesarFiadosDeReceipts, enganchado en manejarWebhookLoyverse junto a
//  aplicarVentas, sin tocarla). Cobrar un abono genera un receipt real en Loyverse (ítem no
//  inventariable "Abono Fiado", SKU guardado en fiados_sku_abono, precio abierto) para que el
//  cierre de caja oficial cuadre, y aplica el monto FIFO contra los fiados más antiguos del
//  cliente. cliente_id = customer_id de Loyverse (el cajero debe asignar/crear el Cliente en
//  Loyverse al fiar; si lo olvida, fiados_sin_cliente/fiados_asignar_cliente lo reconcilian).
// ============================================================
// La cuenta real de Loyverse de Los Cumpas hoy solo tiene Efectivo y Tarjeta (además del método
// "OTROS" dedicado a fiar) — sin Transferencia todavía. Agregar "transferencia" acá cuando se
// cree ese método en Loyverse y se configure payment_type_id_transferencia.
const METODOS_PAGO_FIADO_VALIDOS = ["efectivo", "tarjeta"];

async function configFiadosGet(env, clave) {
  const fila = await get(env, "SELECT valor FROM config WHERE clave = ?", "fiados_" + clave);
  return fila ? fila.valor : null;
}
async function configFiadosSet(env, clave, valor) {
  await run(env, "INSERT INTO config (clave, valor) VALUES (?,?) ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor",
    "fiados_" + clave, String(valor));
}

// Saldo pendiente de UN fiado puntual (monto_total menos lo ya abonado a ESE fiado).
async function saldoDeFiado(env, fiado) {
  const fila = await get(env, "SELECT COALESCE(SUM(monto),0) AS total FROM pagos_fiado WHERE fiado_id = ?", fiado.id);
  return Math.round((fiado.monto_total - (fila ? fila.total : 0)) * 100) / 100;
}

// Sentencias para guardar líneas de un recibo en un fiado (se ejecutan juntas con env.DB.batch).
function sentenciasLineasFiado(env, fiadoId, lineas) {
  const stmts = [];
  for (const li of lineas) {
    const sku = li.sku ? String(li.sku) : "__SIN_SKU__";
    stmts.push(env.DB.prepare(
      "INSERT INTO fiados_lineas (fiado_id, sku, producto_nombre, cantidad, precio_unitario, receipt_line_item_id) VALUES (?,?,?,?,?,?)"
    ).bind(fiadoId, sku, li.item_name || null, li.quantity || 0, li.price || 0, li.id || null));
  }
  return stmts;
}

// Un fiado se guardó con MENOS líneas que el recibo de Loyverse (la petición se cortó a mitad de
// la inserción antigua, una línea por vez): agrega las que faltan. Solo toca fiados sin
// reembolsos ni líneas eliminadas a mano (si no, volvería a agregar lo que se quitó a propósito).
async function completarLineasFiado(env, fiadoId, r) {
  const lineas = r.line_items || [];
  if (!lineas.length) return 0;
  const existentes = (await env.DB.prepare(
    "SELECT sku, cantidad, receipt_line_item_id FROM fiados_lineas WHERE fiado_id = ?").bind(fiadoId).all()).results || [];
  if (existentes.length >= lineas.length) return 0;
  let tocado = null;
  try {
    tocado = await get(env, "SELECT 1 AS x FROM pagos_fiado WHERE fiado_id = ? AND metodo_pago = 'reembolso' LIMIT 1", fiadoId)
      || await get(env, "SELECT 1 AS x FROM fiados_refunds_linea_manual WHERE fiado_id = ? LIMIT 1", fiadoId);
  } catch (e) { /* tabla aún no creada: no hay reembolsos manuales */ }
  if (tocado) return 0;
  const ids = new Set(existentes.map(e => e.receipt_line_item_id).filter(Boolean));
  const usadas = new Set();
  const faltan = lineas.filter(li => {
    if (li.id && ids.has(li.id)) return false;
    const k = existentes.findIndex((e, i) => !usadas.has(i) && !e.receipt_line_item_id &&
      String(e.sku) === (li.sku ? String(li.sku) : "__SIN_SKU__") && Number(e.cantidad) === Number(li.quantity || 0));
    if (k >= 0) { usadas.add(k); return false; }
    return true;
  });
  if (!faltan.length) return 0;
  await env.DB.batch(sentenciasLineasFiado(env, fiadoId, faltan));
  await logMsg(env, "🧾 Fiado " + (r.receipt_number || fiadoId) + ": se completaron " + faltan.length + " línea(s) que faltaban del recibo");
  return faltan.length;
}

// Detecta si un receipt se cerró con el método de pago de fiados y, si es así, crea el fiado +
// sus líneas + un registro de auditoría (el stock físico YA bajó solo, vía el webhook de
// inventario que Los Cumpas ya maneja — esto es solo un registro, no toca productos.stock).
// Idempotente por receipt_id_loyverse: si Loyverse reenvía el mismo webhook, no duplica nada.
async function registrarFiadoDesdeReceipt(env, r, numero) {
  if (r.receipt_type === "REFUND") return; // los reembolsos se procesan aparte, ver revertirFiadoPorRefund
  const nombrePago = await configFiadosGet(env, "payment_type_nombre");
  if (!nombrePago) return; // Fiados no configurado todavía (ver ?action=fiados_configurar)
  const pago = (r.payments || []).find(p => String((p && p.name) || "").trim().toLowerCase() === nombrePago.toLowerCase());
  // Diagnóstico temporal: deja rastro de CADA receipt evaluado (coincida o no), con los nombres
  // de pago tal cual los manda Loyverse — sin esto, un "no coincide" queda invisible (return
  // silencioso) y no hay forma de saber por qué una venta fiada no se detectó.
  // (El log de diagnóstico por cada recibo evaluado se quitó: escribía una fila por recibo en CADA repaso.)
  if (!pago) return;
  const yaExiste = await get(env, "SELECT id, cliente_id FROM fiados WHERE receipt_id_loyverse = ?", numero);
  if (yaExiste) {
    // Si el fiado se registró SIN cliente (el recibo llegó antes de que Loyverse le asignara el
    // cliente) y ahora el mismo recibo ya trae uno, se completa — antes quedaba "sin cliente"
    // para siempre aunque en Loyverse sí tuviera su nombre.
    if (!yaExiste.cliente_id && r.customer_id) {
      await run(env, "UPDATE fiados SET cliente_id = ? WHERE id = ?", r.customer_id, yaExiste.id);
      await logMsg(env, "👤 Fiado " + numero + ": cliente asignado desde Loyverse");
    }
    await completarLineasFiado(env, yaExiste.id, r);
    return;
  }

  const fechaHora = r.receipt_date || r.created_at || new Date().toISOString();
  const ins = await run(env,
    "INSERT INTO fiados (cliente_id, receipt_id_loyverse, monto_total, estado, fecha_hora) VALUES (?,?,?,?,?)",
    r.customer_id || null, numero, r.total_money || 0, "abierto", fechaHora);
  const fiadoId = ins.meta.last_row_id;

  // Todas las líneas van en UN solo batch (antes un INSERT por línea): si la petición que disparó
  // el respaldo terminaba a mitad de camino, el fiado quedaba con solo las primeras líneas.
  await env.DB.batch(sentenciasLineasFiado(env, fiadoId, r.line_items || []));
  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "fiado", null, null, null, null, null,
    "Fiado registrado: receipt " + numero + " · $" + (r.total_money || 0) + (r.customer_id ? "" : " · SIN CLIENTE ASIGNADO en Loyverse"), "");
  await logMsg(env, "🧾 Fiado registrado: receipt " + numero + " · $" + (r.total_money || 0) +
    (r.customer_id ? "" : " · SIN CLIENTE ASIGNADO en Loyverse"));
}

// Respaldo del webhook: trae de Loyverse los recibos de las últimas horas y registra los fiados
// (método de pago configurado, "OTROS") que el webhook todavía no hubiera entregado. Se llama al
// abrir/refrescar la pantalla de Fiados, así un cobro "Otros" hecho en Loyverse aparece al
// instante aunque el webhook llegue tarde. Es idempotente (registrarFiadoDesdeReceipt ignora los
// ya registrados y receipt_id_loyverse es UNIQUE), no revierte nada (anulaciones/reembolsos
// siguen por webhook) y se limita a una pasada cada 10 s por instancia.
let _fiadosSyncUltimo = 0;
async function fiadosSincronizarRecientes(env) {
  const ahora = Date.now();
  if (ahora - _fiadosSyncUltimo < 10000) return;
  _fiadosSyncUltimo = ahora;
  try {
    const nombrePago = await configFiadosGet(env, "payment_type_nombre");
    if (!nombrePago) return;
    const objetivo = String(nombrePago).trim().toLowerCase();
    const desde = new Date(ahora - 3 * 3600 * 1000).toISOString();
    const recibos = await loyverseGetAll(env, "/receipts", "receipts", { created_at_min: desde });
    for (const r of recibos) {
      if (r.cancelled_at || r.receipt_type === "REFUND") continue;
      const numero = r.receipt_number || r.id;
      if (!numero) continue;
      if (!(r.payments || []).some(p => String((p && p.name) || "").trim().toLowerCase() === objetivo)) continue;
      try { await registrarFiadoDesdeReceipt(env, r, numero); }
      catch (e) { await logMsg(env, "⚠️ Respaldo de fiados: receipt " + numero + ": " + e.message); }
    }
  } catch (e) {
    await logMsg(env, "⚠️ Respaldo de fiados (receipts recientes) falló: " + e.message);
  }
}
// Repara fiados ya guardados con menos líneas que su recibo: detecta los que la suma de líneas no
// alcanza el total (últimos 3 días) y vuelve a leer ese recibo de Loyverse para completarlos.
let _fiadosReparoUltimo = 0;
async function fiadosCompletarIncompletos(env) {
  const ahora = Date.now();
  if (ahora - _fiadosReparoUltimo < 300000) return;
  _fiadosReparoUltimo = ahora;
  try {
    const desde = new Date(ahora - 3 * 86400000).toISOString();
    const { results } = await env.DB.prepare(
      `SELECT f.id, f.receipt_id_loyverse AS numero FROM fiados f
       WHERE f.estado = 'abierto' AND f.fecha_hora >= ? AND f.monto_total - COALESCE((SELECT SUM(l.cantidad * l.precio_unitario) FROM fiados_lineas l WHERE l.fiado_id = f.id), 0) > 5
       ORDER BY f.id DESC LIMIT 5`).bind(desde).all();
    for (const f of (results || [])) {
      try {
        const r = await loyverseGet(env, "/receipts/" + encodeURIComponent(f.numero), {});
        if (r && !r.cancelled_at) await completarLineasFiado(env, f.id, r);
      } catch (e) { /* recibo no encontrado o Loyverse lento: se reintenta en la próxima pasada */ }
    }
  } catch (e) { /* silencioso: es solo una reparación oportunista */ }
}
// Igual que arriba pero sin dejar la pantalla esperando más de 8 s si Loyverse está lento.
async function fiadosSincronizarRapido(env) {
  await Promise.race([fiadosSincronizarRecientes(env).then(() => fiadosCompletarIncompletos(env)), new Promise(res => setTimeout(res, 8000))]);
}

// Reembolso en Loyverse (receipt_type="REFUND", refund_for=<receipt original>) de una venta que
// había sido fiada. IMPORTANTE sobre stock: Loyverse ya devuelve el stock físico solo al
// reembolsar — llega vía el webhook de inventario existente, sin ningún código nuestro de por
// medio. Acá NUNCA se llama a sumarStockLoyverse/loyversePost de inventario — duplicaría el
// stock que Loyverse ya devolvió. Solo se ajusta el saldo del fiado: se inserta un pagos_fiado
// con metodo_pago='reembolso' por el monto reembolsado. No se toca fiados.monto_total — se
// preserva el monto original de la venta para que el historial siga siendo fiel.
async function revertirFiadoPorRefund(env, r) {
  const receiptOriginal = String(r.refund_for || "");
  if (!receiptOriginal) return;
  const fiado = await get(env, "SELECT * FROM fiados WHERE receipt_id_loyverse = ?", receiptOriginal);
  if (!fiado) return; // esa venta no era un fiado, nada que hacer

  const receiptRefund = String(r.receipt_number || r.id || "");
  // Si accionFiadosEliminarLinea ya generó este mismo reembolso a mano (borrado de línea desde
  // la webapp), el saldo del fiado ya se ajustó ahí mismo, sin esperar el webhook.
  const yaManual = await get(env, "SELECT 1 AS x FROM fiados_refunds_linea_manual WHERE receipt_refund_numero = ?", receiptRefund);
  if (yaManual) return;
  const yaProcesado = await get(env,
    "SELECT id FROM pagos_fiado WHERE fiado_id = ? AND receipt_id_loyverse_abono = ?", fiado.id, receiptRefund);
  if (yaProcesado) return;

  const saldoActual = await saldoDeFiado(env, fiado);
  if (saldoActual <= 0) {
    await logMsg(env, "ℹ️ Reembolso recibido (receipt " + receiptRefund + ") para un fiado que ya estaba saldado (fiado " + fiado.id + ") — no hay nada que revertir.");
    return;
  }
  const montoAplicar = Math.min(saldoActual, Number(r.total_money) || saldoActual);
  const cierraFiado = montoAplicar >= saldoActual;
  await run(env, "INSERT INTO pagos_fiado (cliente_id, fiado_id, monto, fecha_hora, metodo_pago, receipt_id_loyverse_abono) VALUES (?,?,?,?,?,?)",
    fiado.cliente_id, fiado.id, montoAplicar, new Date().toISOString(), "reembolso", receiptRefund);
  if (cierraFiado) await run(env, "UPDATE fiados SET estado = 'pagado' WHERE id = ?", fiado.id);
  await logMsg(env, "↩️ Fiado reembolsado en Loyverse: fiado " + fiado.id + " (venta " + receiptOriginal + ") · $" + montoAplicar +
    " revertido vía receipt " + receiptRefund + (cierraFiado ? " · fiado cerrado" : " · queda saldo $" + Math.round((saldoActual - montoAplicar) * 100) / 100));
}

// Venta anulada en Loyverse (cancelled_at) — si era un fiado, se cierra entero (se trata igual
// que si se hubiera reembolsado el saldo completo, sin importar si hubo abonos parciales).
async function revertirFiadoPorCancelacion(env, r, numero) {
  const fiado = await get(env, "SELECT * FROM fiados WHERE receipt_id_loyverse = ?", numero);
  if (!fiado) return; // esa venta no era un fiado, nada que hacer
  const yaProcesado = await get(env,
    "SELECT id FROM pagos_fiado WHERE fiado_id = ? AND receipt_id_loyverse_abono = ? AND metodo_pago = 'anulado'", fiado.id, numero);
  if (yaProcesado) return;

  const saldoActual = await saldoDeFiado(env, fiado);
  if (saldoActual <= 0) {
    await logMsg(env, "ℹ️ Venta anulada en Loyverse (receipt " + numero + ") de un fiado que ya estaba saldado (fiado " + fiado.id + ") — no hay nada que revertir.");
    return;
  }
  await run(env, "INSERT INTO pagos_fiado (cliente_id, fiado_id, monto, fecha_hora, metodo_pago, receipt_id_loyverse_abono) VALUES (?,?,?,?,?,?)",
    fiado.cliente_id, fiado.id, saldoActual, new Date().toISOString(), "anulado", numero);
  await run(env, "UPDATE fiados SET estado = 'pagado' WHERE id = ?", fiado.id);
  await logMsg(env, "🗑️ Venta fiada anulada en Loyverse: fiado " + fiado.id + " (receipt " + numero + ") · $" + saldoActual + " · fiado cerrado");
}

// Punto de entrada de Fiados dentro del webhook receipts.update — llamado junto a aplicarVentas
// (sin reemplazarla), mismo criterio de 3 casos mutuamente excluyentes que usa Marín: venta
// anulada, reembolso, o venta normal (que puede o no ser un fiado).
async function procesarFiadosDeReceipts(env, receipts) {
  if (!receipts || !receipts.length) return;
  for (const r of receipts) {
    const numero = r.receipt_number || r.id;
    if (!numero) continue;
    try {
      if (r.cancelled_at) {
        await revertirFiadoPorCancelacion(env, r, numero);
      } else if (r.receipt_type === "REFUND" && r.refund_for) {
        await revertirFiadoPorRefund(env, r);
      } else {
        await registrarFiadoDesdeReceipt(env, r, numero);
      }
    } catch (e) {
      await logMsg(env, "❌ Error procesando fiado (receipt " + numero + "): " + e.message);
    }
  }
}

// Cobro de un abono: aplica el monto FIFO contra los fiados más antiguos del cliente y genera
// un receipt real en Loyverse (ítem "Abono Fiado") para que el cierre de caja oficial cuadre.
// Líneas de varios fiados de una vez (en tandas de 90 ids por el límite de parámetros de D1),
// agrupadas por fiado_id con el mismo shape que devolvía la consulta individual.
async function lineasDeFiadosPorId(env, ids) {
  const porFiado = {};
  const LOTE = 90;
  const tandas = [];
  for (let i = 0; i < ids.length; i += LOTE) tandas.push(ids.slice(i, i + LOTE));
  const resultados = await Promise.all(tandas.map(lote => env.DB.prepare(
    `SELECT fiado_id, sku, producto_nombre, cantidad, precio_unitario FROM fiados_lineas WHERE fiado_id IN (${lote.map(() => "?").join(",")}) ORDER BY id`
  ).bind(...lote).all().then(r => r.results || [])));
  resultados.flat().forEach(l => {
    (porFiado[l.fiado_id] = porFiado[l.fiado_id] || []).push(
      { sku: l.sku, producto_nombre: l.producto_nombre, cantidad: l.cantidad, precio_unitario: l.precio_unitario });
  });
  return porFiado;
}

async function accionFiadosCobrar(env, payload) {
  const clienteId = String((payload && payload.cliente_id) || "");
  const monto = Number(payload && payload.monto);
  const metodoPago = String((payload && payload.metodo_pago) || "").toLowerCase();
  if (!clienteId) throw new Error("Falta cliente_id");
  if (!monto || monto <= 0) throw new Error("El monto debe ser mayor a 0");
  if (!METODOS_PAGO_FIADO_VALIDOS.includes(metodoPago)) throw new Error("metodo_pago inválido: " + metodoPago);

  // Antes: un SELECT de saldo por fiado y, por cada fiado cubierto, un INSERT + un UPDATE + un
  // SELECT de líneas, todos seriales (con una cuenta larga el cobro tardaba muchísimo en
  // responder). Ahora el saldo viene en la misma consulta de los fiados, las líneas se leen en
  // una consulta por tandas y todas las escrituras van en UN solo env.DB.batch (una transacción:
  // o se registran todos los pagos o ninguno). Mismas validaciones y misma respuesta.
  const { results: fiadosAbiertos } = await env.DB.prepare(
    `SELECT f.*, COALESCE((SELECT SUM(p.monto) FROM pagos_fiado p WHERE p.fiado_id = f.id), 0) AS pagado
     FROM fiados f WHERE f.cliente_id = ? AND f.estado = 'abierto' ORDER BY f.fecha_hora ASC`).bind(clienteId).all();
  if (!fiadosAbiertos.length) throw new Error("Este cliente no tiene fiados abiertos");

  // Primera pasada: calcular hasta dónde alcanza el monto SIN escribir nada todavía — así se
  // puede rechazar de entrada un monto que supera la deuda total sin dejar cambios a medias.
  // El saldo de cada fiado ya viene calculado (igual que saldoDeFiado) en la consulta de arriba.
  const saldos = fiadosAbiertos.map(f => Math.round((f.monto_total - f.pagado) * 100) / 100);
  let restante = monto, deudaTotal = 0;
  const aplicaciones = [];
  fiadosAbiertos.forEach((f, i) => {
    const saldo = saldos[i];
    if (saldo <= 0) return;
    deudaTotal += saldo;
    if (restante <= 0) return;
    const aplicado = Math.min(restante, saldo);
    aplicaciones.push({ fiado: f, saldo, aplicado, cierraFiado: aplicado >= saldo });
    restante -= aplicado;
  });
  deudaTotal = Math.round(deudaTotal * 100) / 100;
  // Los productos por peso dejan deudas con decimales ($12.490,5) y la pantalla cobra en pesos
  // enteros ($12.491): una diferencia menor a $1 se acepta como pago total (cada fiado se cierra
  // por su saldo exacto, las aplicaciones de arriba ya quedan así).
  if (monto > deudaTotal && monto - deudaTotal >= 1) {
    throw new Error("El monto ($" + monto + ") supera la deuda total del cliente ($" + deudaTotal + ")");
  }

  // Resolver el variant_id del ítem "Abono Fiado" (ya sincronizado como cualquier producto vía
  // items.update) y el payment_type_id del método elegido (guardado una vez con
  // fiados_configurar — nunca se adivina el nombre exacto configurado en la cuenta). sku_abono,
  // payment_type_id y store_id no dependen entre sí — se piden en paralelo, no uno tras otro.
  const [skuAbono, paymentTypeId, storeInfo] = await Promise.all([
    configFiadosGet(env, "sku_abono"),
    configFiadosGet(env, "payment_type_id_" + metodoPago),
    obtenerStoreId(env)
  ]);
  if (!skuAbono) throw new Error("Fiados no configurado: falta fiados_sku_abono (correr ?action=fiados_configurar)");
  const itemAbono = await get(env, "SELECT variant_id FROM productos WHERE sku = ?", skuAbono);
  if (!itemAbono || !itemAbono.variant_id) {
    throw new Error("No se encontró el ítem 'Abono Fiado' (SKU " + skuAbono + ") en el catálogo — créalo en Loyverse con ese SKU exacto y sincroniza");
  }
  if (!paymentTypeId) {
    throw new Error("Falta configurar payment_type_id_" + metodoPago + " (correr ?action=fiados_diagnostico_payment_types y luego ?action=fiados_configurar)");
  }

  const { storeId } = storeInfo;
  // El recibo en Loyverse y la lectura de líneas (para el comprobante) no dependen entre sí.
  const [creado, lineasPorFiado] = await Promise.all([
    loyversePost(env, "/receipts", {
      store_id: storeId,
      customer_id: clienteId,
      line_items: [{ variant_id: itemAbono.variant_id, quantity: 1, price: monto }],
      payments: [{ payment_type_id: paymentTypeId, money_amount: monto }]
    }),
    lineasDeFiadosPorId(env, aplicaciones.map(ap => ap.fiado.id))
  ]);
  const receiptAbono = creado.receipt_number || creado.id;
  // Id de la línea del recibo recién creado — necesario más adelante para poder deshacer este
  // cobro con un reembolso puntual de Loyverse (ver accionFiadosDeshacerCobro), mismo dato que
  // ya se guarda para las líneas de un fiado (fiados_lineas.receipt_line_item_id).
  const lineaAbonoId = (creado.line_items && creado.line_items[0] && creado.line_items[0].id) || null;

  const fechaHoraAbono = new Date().toISOString();
  const escrituras = [];
  const fiadosCubiertos = [];
  for (const ap of aplicaciones) {
    escrituras.push(env.DB.prepare(
      "INSERT INTO pagos_fiado (cliente_id, fiado_id, monto, fecha_hora, metodo_pago, receipt_id_loyverse_abono, receipt_line_item_id_abono) VALUES (?,?,?,?,?,?,?)"
    ).bind(clienteId, ap.fiado.id, ap.aplicado, fechaHoraAbono, metodoPago, receiptAbono, lineaAbonoId));
    if (ap.cierraFiado) escrituras.push(env.DB.prepare("UPDATE fiados SET estado = 'pagado' WHERE id = ?").bind(ap.fiado.id));
    fiadosCubiertos.push({
      fiadoId: ap.fiado.id, fechaHora: ap.fiado.fecha_hora, montoAplicado: ap.aplicado,
      quedaAbierto: !ap.cierraFiado, saldoRestanteFiado: Math.round((ap.saldo - ap.aplicado) * 100) / 100,
      lineas: lineasPorFiado[ap.fiado.id] || []
    });
  }
  await env.DB.batch(escrituras);
  await logMsg(env, "💰 Abono fiado cobrado: cliente " + clienteId + " · $" + monto + " (" + metodoPago + ") · receipt " + receiptAbono);

  return { ok: true, saldoRestante: Math.max(0, Math.round((deudaTotal - monto) * 100) / 100), fiadosCubiertos, receiptAbono };
}

// Deshace un cobro completo por error del cajero (mismo criterio que accionFiadosEliminarLinea
// para líneas de fiado): genera un REEMBOLSO real en Loyverse del recibo de abono (usando
// receipt_line_item_id_abono, guardado desde accionFiadosCobrar) para que la caja quede
// reflejando la realidad, borra los pagos_fiado de ese cobro (puede haber cubierto más de un
// fiado a la vez, FIFO) y reabre cualquier fiado que ese cobro hubiera dejado 'pagado'. Pagos
// de antes de que existiera receipt_line_item_id_abono usan un camino de respaldo: se revierte
// local nomás, sin reembolso automático en Loyverse (aviso no fatal, igual que el resto de la app).
async function accionFiadosDeshacerCobro(env, payload) {
  const receiptAbono = String((payload && payload.receipt_id_loyverse_abono) || "").trim();
  if (!receiptAbono) throw new Error("Falta receipt_id_loyverse_abono");

  const { results: pagos } = await env.DB.prepare(
    "SELECT * FROM pagos_fiado WHERE receipt_id_loyverse_abono = ? AND metodo_pago IN ('efectivo','tarjeta')"
  ).bind(receiptAbono).all();
  if (!pagos.length) throw new Error("Cobro no encontrado (puede que ya se haya deshecho)");

  const montoTotal = Math.round(pagos.reduce((s, p) => s + p.monto, 0) * 100) / 100;
  const lineaAbonoId = pagos[0].receipt_line_item_id_abono;

  let aviso;
  if (lineaAbonoId) {
    let yaEstabaReembolsada = false;
    try {
      await loyversePost(env, "/receipts/" + receiptAbono + "/refund", {
        line_items: [{ id: lineaAbonoId, quantity: 1 }]
      });
    } catch (e) {
      const msg = String((e && e.message) || "");
      // Mismo caso de respaldo que accionFiadosEliminarLinea: un intento anterior ya generó el
      // reembolso en Loyverse pero la respuesta nunca volvió a completarse acá.
      yaEstabaReembolsada = /Not enough item quantity to refund \(0(\.0+)?\s*\//i.test(msg);
      if (!yaEstabaReembolsada) {
        throw new Error("No se pudo generar el reembolso en Loyverse para este cobro (" + msg + ") — no se deshizo nada, reintenta.");
      }
    }
    if (yaEstabaReembolsada) {
      await logMsg(env, "ℹ️ El cobro (receipt " + receiptAbono + ") ya estaba reembolsado en Loyverse (un intento anterior no llegó a completarse acá) — se completa la reversión local.");
    }
  } else {
    aviso = "⚠️ Este cobro es anterior a que se guardara el dato necesario para reembolsarlo en Loyverse automáticamente — revísalo a mano ahí (recibo " + receiptAbono + ", $" + montoTotal + ").";
  }

  const fiadosIds = [...new Set(pagos.map(p => p.fiado_id))];
  await run(env, "DELETE FROM pagos_fiado WHERE receipt_id_loyverse_abono = ? AND metodo_pago IN ('efectivo','tarjeta')", receiptAbono);

  let fiadosReabiertos = 0;
  for (const fiadoId of fiadosIds) {
    const fiado = await get(env, "SELECT * FROM fiados WHERE id = ?", fiadoId);
    if (!fiado) continue;
    if (fiado.estado === "pagado") {
      const saldo = await saldoDeFiado(env, fiado);
      if (saldo > 0.5) {
        await run(env, "UPDATE fiados SET estado = 'abierto' WHERE id = ?", fiadoId);
        fiadosReabiertos++;
      }
    }
  }

  await logMsg(env, "↩️ Cobro fiado deshecho: receipt " + receiptAbono + " · $" + montoTotal +
    " · " + fiadosIds.length + " fiado(s) afectado(s)" + (fiadosReabiertos ? " · " + fiadosReabiertos + " reabierto(s)" : ""));

  const out = { ok: true, receiptAbono, montoRevertido: montoTotal, fiadosAfectados: fiadosIds.length, fiadosReabiertos };
  if (aviso) out.aviso = aviso;
  return out;
}

// Guarda una sola vez la configuración de Fiados — nunca se adivina el nombre/SKU/IDs reales de
// la cuenta. Expuesta como GET (a diferencia de Marín) para que el dueño la dispare abriendo una
// URL desde el celular, sin necesitar otra herramienta.
async function accionFiadosConfigurar(env, params) {
  const guardadas = {};
  for (const metodo of METODOS_PAGO_FIADO_VALIDOS) {
    const valor = params.get("payment_type_id_" + metodo);
    if (valor) { await configFiadosSet(env, "payment_type_id_" + metodo, valor); guardadas["payment_type_id_" + metodo] = valor; }
  }
  const nombrePago = params.get("payment_type_nombre_fiado");
  if (nombrePago) { await configFiadosSet(env, "payment_type_nombre", nombrePago); guardadas.payment_type_nombre_fiado = nombrePago; }
  const skuAbono = params.get("sku_abono_fiado");
  if (skuAbono) { await configFiadosSet(env, "sku_abono", skuAbono); guardadas.sku_abono_fiado = skuAbono; }
  if (!Object.keys(guardadas).length) throw new Error("No se recibió ningún parámetro para guardar");
  return { guardadas };
}

// Saneamiento: reasigna a mano el cliente de un fiado que quedó sin customer_id (el cajero
// olvidó asignar/crear el Cliente en Loyverse al fiar).
async function accionFiadosAsignarCliente(env, payload) {
  const fiadoId = Number(payload && payload.fiado_id);
  const clienteId = String((payload && payload.cliente_id) || "");
  if (!fiadoId) throw new Error("Falta fiado_id");
  if (!clienteId) throw new Error("Falta cliente_id");
  const fiado = await get(env, "SELECT id FROM fiados WHERE id = ?", fiadoId);
  if (!fiado) throw new Error("Fiado no encontrado: " + fiadoId);
  await run(env, "UPDATE fiados SET cliente_id = ? WHERE id = ?", clienteId, fiadoId);
  return { ok: true, fiadoId, clienteId };
}

// Fusiona dos clientes en Fiados (misma persona con 2 registros distintos en Loyverse) —
// reasigna TODOS los fiados (abiertos y ya pagados) y todos los pagos_fiado del cliente origen
// al cliente destino. El origen simplemente deja de tener fiados propios (no se borra nada).
async function accionFiadosFusionarClientes(env, payload) {
  const origenId = String((payload && payload.cliente_origen_id) || "");
  const destinoId = String((payload && payload.cliente_destino_id) || "");
  if (!origenId) throw new Error("Falta cliente_origen_id");
  if (!destinoId) throw new Error("Falta cliente_destino_id");
  if (origenId === destinoId) throw new Error("No se puede fusionar un cliente consigo mismo");
  await env.DB.batch([
    env.DB.prepare("UPDATE fiados SET cliente_id = ? WHERE cliente_id = ?").bind(destinoId, origenId),
    env.DB.prepare("UPDATE pagos_fiado SET cliente_id = ? WHERE cliente_id = ?").bind(destinoId, origenId)
  ]);
  await logMsg(env, "🔀 Clientes fusionados en Fiados: " + origenId + " → " + destinoId);
  return { ok: true, origenId, destinoId };
}

// Un ticket quedó como fiado ("Otros") por error del cajero, pero el cliente SÍ pagó con otro
// medio (efectivo/tarjeta). Loyverse no deja cambiar el medio de pago de una boleta cerrada:
// se crea una boleta nueva con los mismos productos pagada con el medio correcto y DESPUÉS se
// reembolsa la original completa (si falla la nueva no se toca nada; si falla el reembolso se
// intenta anular la nueva, y si tampoco se puede, el error dice cuál quedó duplicada).
async function accionFiadosCambiarMedioPago(env, payload) {
  const fiadoId = Number(payload && payload.fiado_id);
  const metodo = String((payload && payload.metodo_pago) || "").toLowerCase();
  if (!fiadoId) throw new Error("Falta fiado_id");
  if (!METODOS_PAGO_FIADO_VALIDOS.includes(metodo)) throw new Error("Medio de pago no válido: " + metodo);

  const fiado = await get(env, "SELECT * FROM fiados WHERE id = ?", fiadoId);
  if (!fiado) throw new Error("El fiado no existe");
  if (fiado.estado !== "abierto") throw new Error("Este fiado ya no está abierto");
  const filaPagado = await get(env, "SELECT COALESCE(SUM(monto),0) AS total FROM pagos_fiado WHERE fiado_id = ?", fiado.id);
  if (filaPagado && filaPagado.total > 0) throw new Error("Este fiado ya tiene abonos — no se puede cambiar el medio de pago");

  const { results: lineas } = await env.DB.prepare("SELECT * FROM fiados_lineas WHERE fiado_id = ?").bind(fiado.id).all();
  if (!lineas.length) throw new Error("El fiado no tiene líneas");
  if (lineas.some(l => !l.receipt_line_item_id)) throw new Error("Fiado antiguo sin ids de línea de Loyverse — usa 'Solo eliminar'");
  const totalLineas = Math.round(lineas.reduce((s, l) => s + l.cantidad * l.precio_unitario, 0) * 100) / 100;
  if (Math.abs(totalLineas - fiado.monto_total) >= 1) {
    throw new Error("El total del fiado ($" + fiado.monto_total + ") no coincide con sus líneas ($" + totalLineas + ", ¿había descuento?) — no se cambió nada");
  }

  const skus = [...new Set(lineas.map(l => l.sku))];
  const { results: prods } = await env.DB.prepare(
    "SELECT sku, variant_id FROM productos WHERE sku IN (" + skus.map(() => "?").join(",") + ")").bind(...skus).all();
  const variantPorSku = {};
  prods.forEach(p => { variantPorSku[p.sku] = p.variant_id; });
  if (lineas.some(l => !variantPorSku[l.sku])) throw new Error("Hay productos del ticket que ya no están en el catálogo — usa 'Solo eliminar'");

  const [paymentTypeId, storeInfo] = await Promise.all([
    configFiadosGet(env, "payment_type_id_" + metodo), obtenerStoreId(env)
  ]);
  if (!paymentTypeId) throw new Error("Falta configurar payment_type_id_" + metodo);

  const nueva = await loyversePost(env, "/receipts", {
    store_id: storeInfo.storeId,
    line_items: lineas.map(l => ({ variant_id: variantPorSku[l.sku], quantity: l.cantidad, price: l.precio_unitario })),
    payments: [{ payment_type_id: paymentTypeId, money_amount: totalLineas }]
  });
  const receiptNueva = nueva.receipt_number || nueva.id;

  let refundCreado;
  try {
    refundCreado = await loyversePost(env, "/receipts/" + fiado.receipt_id_loyverse + "/refund", {
      line_items: lineas.map(l => ({ id: l.receipt_line_item_id, quantity: l.cantidad }))
    });
  } catch (e) {
    let msgAnular = "";
    try {
      await loyversePost(env, "/receipts/" + receiptNueva + "/refund", {
        line_items: (nueva.line_items || []).map(li => ({ id: li.id, quantity: li.quantity }))
      });
      msgAnular = " La boleta nueva " + receiptNueva + " se anuló; no cambió nada.";
    } catch (e2) {
      msgAnular = " ATENCIÓN: la boleta nueva " + receiptNueva + " quedó creada y la original sigue — venta duplicada, revísalo en Loyverse.";
    }
    throw new Error("No se pudo reembolsar la boleta original (" + String((e && e.message) || e) + ")." + msgAnular);
  }
  const receiptRefund = String((refundCreado && (refundCreado.receipt_number || refundCreado.id)) || "");
  const escrituras = [
    env.DB.prepare("DELETE FROM fiados_lineas WHERE fiado_id = ?").bind(fiado.id),
    env.DB.prepare("UPDATE fiados SET estado = 'pagado', monto_total = 0 WHERE id = ?").bind(fiado.id)
  ];
  if (receiptRefund) {
    escrituras.unshift(env.DB.prepare(
      "INSERT OR IGNORE INTO fiados_refunds_linea_manual (receipt_refund_numero, fiado_id, creado) VALUES (?,?,?)"
    ).bind(receiptRefund, fiado.id, new Date().toISOString()));
  }
  await env.DB.batch(escrituras);
  await logMsg(env, "🔁 Fiado " + fiado.id + " pasado a " + metodo + ": boleta original " + fiado.receipt_id_loyverse +
    " reembolsada (" + receiptRefund + "), boleta nueva " + receiptNueva + " · $" + totalLineas);
  return { ok: true, fiadoId: fiado.id, receiptNueva, receiptReembolso: receiptRefund, monto: totalLineas };
}

// Borra UNA línea de un fiado abierto (el cajero cargó de más por error). Camino correcto:
// genera un REEMBOLSO real en Loyverse para esa línea puntual, referenciando
// fiados_lineas.receipt_line_item_id — así Loyverse restockea solo (mirror pasivo vía el
// webhook de inventario existente, nunca se llama a sumarStockLoyverse acá) y el recibo
// original en Loyverse queda reflejando la realidad. El reembolso se marca en
// fiados_refunds_linea_manual para que, cuando el webhook de ESE MISMO reembolso llegue
// después, revertirFiadoPorRefund lo ignore. Fiados sin ese id (creados antes, o líneas sin SKU
// reconocido) usan un camino de respaldo: ajuste directo de stock, sin recibo en Loyverse.
// Nunca borra la fila `fiados` (se marca 'pagado' si queda en 0, igual que un cobro normal).
async function accionFiadosEliminarLinea(env, payload) {
  const lineaId = Number(payload && payload.linea_id);
  if (!lineaId) throw new Error("Falta linea_id");

  const linea = await get(env, "SELECT * FROM fiados_lineas WHERE id = ?", lineaId);
  if (!linea) throw new Error("Línea no encontrada (puede que ya se haya eliminado)");

  const fiado = await get(env, "SELECT * FROM fiados WHERE id = ?", linea.fiado_id);
  if (!fiado) throw new Error("El fiado de esta línea no existe");
  if (fiado.estado !== "abierto") throw new Error("Este fiado ya no está abierto — no se puede editar");

  const montoLinea = Math.round(linea.cantidad * linea.precio_unitario * 100) / 100;
  const filaPagado = await get(env, "SELECT COALESCE(SUM(monto),0) AS total FROM pagos_fiado WHERE fiado_id = ?", fiado.id);
  const pagado = filaPagado ? filaPagado.total : 0;
  const nuevoMontoTotal = Math.round((fiado.monto_total - montoLinea) * 100) / 100;

  if (nuevoMontoTotal < pagado) {
    throw new Error("No se puede eliminar: este fiado ya tiene un abono de $" + pagado +
      ", y el nuevo total quedaría en $" + nuevoMontoTotal + ", menor a lo pagado");
  }

  let avisoStock;
  if (linea.receipt_line_item_id && linea.cantidad > 0) {
    let refundCreado, yaEstabaReembolsada = false;
    try {
      refundCreado = await loyversePost(env, "/receipts/" + fiado.receipt_id_loyverse + "/refund", {
        line_items: [{ id: linea.receipt_line_item_id, quantity: linea.cantidad }]
      });
    } catch (e) {
      const msg = String((e && e.message) || "");
      // Un intento anterior ya reembolsó esta línea en Loyverse pero la respuesta nunca llegó a
      // completarse acá (timeout/corte de red) — se detecta el mensaje puntual y se completa el
      // borrado local igual, confiando en Loyverse como fuente de verdad.
      yaEstabaReembolsada = /Not enough item quantity to refund \(0(\.0+)?\s*\//i.test(msg);
      if (!yaEstabaReembolsada) {
        throw new Error("No se pudo generar el reembolso en Loyverse para esta línea (" + msg + ") — no se eliminó nada, reintenta.");
      }
    }
    if (yaEstabaReembolsada) {
      await logMsg(env, "ℹ️ La línea ya estaba reembolsada en Loyverse (un intento anterior no llegó a completarse acá) — fiado " +
        fiado.id + " · " + (linea.producto_nombre || linea.sku) + " · se completa el borrado local.");
    } else {
      const receiptRefund = String((refundCreado && (refundCreado.receipt_number || refundCreado.id)) || "");
      if (receiptRefund) {
        await run(env, "INSERT OR IGNORE INTO fiados_refunds_linea_manual (receipt_refund_numero, fiado_id, creado) VALUES (?,?,?)",
          receiptRefund, fiado.id, new Date().toISOString());
      }
      await logMsg(env, "↩️ Línea de fiado reembolsada en Loyverse: " + (linea.producto_nombre || linea.sku) +
        " · fiado " + fiado.id + " · receipt reembolso " + receiptRefund);
    }
  } else if (linea.sku && linea.sku !== "__SIN_SKU__" && linea.cantidad > 0) {
    // Camino de respaldo: fiado creado antes de guardar receipt_line_item_id — sin ese id no se
    // le puede pedir a Loyverse un reembolso puntual de esta línea.
    const productoRow = await get(env, "SELECT * FROM productos WHERE sku = ?", linea.sku);
    if (!productoRow) {
      avisoStock = "⚠️ SKU " + linea.sku + " ya no existe en el catálogo — no se pudo devolver el stock. Revísalo a mano.";
    } else {
      try {
        const res = await sumarStockLoyverse(env, productoRow, linea.cantidad);
        if (res.ok) {
          await logMsg(env, "↩️ Línea de fiado eliminada (fiado antiguo, sin reembolso en Loyverse), stock devuelto: " +
            (linea.producto_nombre || linea.sku) + " · " + res.antes + " → " + res.despues);
        } else {
          avisoStock = "⚠️ No se pudo devolver el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
        }
      } catch (e) {
        avisoStock = "⚠️ No se pudo devolver el stock en Loyverse. Revísalo a mano.";
      }
    }
  }

  await run(env, "DELETE FROM fiados_lineas WHERE id = ?", lineaId);

  const EPS = 0.5;
  let fiadoPagado = false;
  if (nuevoMontoTotal <= EPS) {
    await run(env, "UPDATE fiados SET estado = 'pagado', monto_total = 0 WHERE id = ?", fiado.id);
    fiadoPagado = true;
  } else {
    await run(env, "UPDATE fiados SET monto_total = ? WHERE id = ?", nuevoMontoTotal, fiado.id);
  }

  await logMsg(env, "🗑️ Línea de fiado eliminada: fiado " + fiado.id + " · " + linea.cantidad +
    " × " + (linea.producto_nombre || linea.sku) + (fiadoPagado ? " · fiado quedó saldado" : ""));

  const out = { ok: true, fiadoId: fiado.id, fiadoPagado, nuevoMontoTotal: fiadoPagado ? 0 : nuevoMontoTotal };
  if (avisoStock) out.avisoStock = avisoStock;
  return out;
}

// Saldo total + detalle de fiados abiertos de UN cliente — usado por la pantalla de cobro.
async function repFiadosCliente(env, clienteId) {
  if (!clienteId) throw new Error("Falta cliente_id");
  const { results: fiadosAbiertos } = await env.DB.prepare(`
    SELECT f.id, f.fecha_hora, f.monto_total, (f.monto_total - COALESCE((SELECT SUM(p.monto) FROM pagos_fiado p WHERE p.fiado_id = f.id),0)) AS saldo
    FROM fiados f
    WHERE f.cliente_id = ? AND f.estado = 'abierto'
    ORDER BY f.fecha_hora ASC`).bind(clienteId).all();
  if (!fiadosAbiertos.length) return { saldoTotal: 0, fiadosAbiertos: [] };

  const ids = fiadosAbiertos.map(f => f.id);
  const placeholders = ids.map(() => "?").join(",");
  const { results: todasLasLineas } = await env.DB.prepare(
    `SELECT id, fiado_id, sku, producto_nombre, cantidad, precio_unitario FROM fiados_lineas WHERE fiado_id IN (${placeholders})`
  ).bind(...ids).all();
  const lineasPorFiado = {};
  todasLasLineas.forEach(l => {
    (lineasPorFiado[l.fiado_id] = lineasPorFiado[l.fiado_id] || []).push(
      { id: l.id, sku: l.sku, producto_nombre: l.producto_nombre, cantidad: l.cantidad, precio_unitario: l.precio_unitario });
  });

  let saldoTotal = 0;
  const detalle = fiadosAbiertos.map(f => {
    const saldo = Math.round(f.saldo * 100) / 100;
    saldoTotal += saldo;
    return { fiadoId: f.id, fechaHora: f.fecha_hora, montoTotal: f.monto_total, recibo: f.receipt_id_loyverse, saldo, lineas: lineasPorFiado[f.id] || [] };
  });
  return { saldoTotal: Math.round(saldoTotal * 100) / 100, fiadosAbiertos: detalle };
}

// Caché del catálogo completo de clientes de Loyverse (TTL 60s) — el buscador de clientes lo
// pedía completo en cada tecleo sin caché, siendo un catálogo que cambia poco.
let _fiadosCustomersCache = null;
let _fiadosCustomersCacheAt = 0;
const FIADOS_CUSTOMERS_CACHE_MS = 60000;
async function loyverseCustomersCacheados(env) {
  const ahora = Date.now();
  if (_fiadosCustomersCache && (ahora - _fiadosCustomersCacheAt) < FIADOS_CUSTOMERS_CACHE_MS) return _fiadosCustomersCache;
  _fiadosCustomersCache = await loyverseGetAll(env, "/customers", "customers");
  _fiadosCustomersCacheAt = ahora;
  return _fiadosCustomersCache;
}

// Búsqueda de clientes por nombre contra Loyverse — NUNCA devuelve el catálogo completo salvo
// que se pida explícito con `todos` (privacidad).
async function repClientesBuscar(env, queryTexto, todos) {
  const texto = String(queryTexto || "").trim();
  if (!texto && !todos) return { clientes: [] };
  const normalizado = texto.toLowerCase();
  const todosClientes = await loyverseCustomersCacheados(env);
  const filtrados = todos ? todosClientes : todosClientes.filter(c => String(c.name || "").toLowerCase().includes(normalizado));
  return { clientes: filtrados.map(c => ({ id: c.id, nombre: c.name, telefono: c.phone_number || "" })) };
}

// Lista de clientes que SÍ tienen fiado abierto (para la Vista A de fiados.html) — nunca la
// lista completa de clientes de Loyverse, solo el subconjunto que efectivamente debe algo.
const _nombresClienteCache = new Map();
const NOMBRES_CLIENTE_CACHE_MS = 600000;
async function repFiadosResumen(env) {
  const { results: porCliente } = await env.DB.prepare(`
    SELECT f.cliente_id AS cliente_id, COUNT(*) AS fiados_abiertos, MIN(f.fecha_hora) AS fiado_mas_antiguo,
           SUM(f.monto_total - COALESCE((SELECT SUM(p.monto) FROM pagos_fiado p WHERE p.fiado_id = f.id),0)) AS saldo
    FROM fiados f
    WHERE f.estado = 'abierto' AND f.cliente_id IS NOT NULL
    GROUP BY f.cliente_id`).all();
  if (!porCliente.length) return { clientes: [] };
  const clientes = porCliente.map(f => ({
    clienteId: f.cliente_id, fiadosAbiertos: f.fiados_abiertos,
    saldo: Math.round((f.saldo || 0) * 100) / 100, fiadoMasAntiguo: f.fiado_mas_antiguo
  }));
  // Solo se le pregunta a Loyverse por los clientes cuyo nombre no se conoce (o venció, 10 min);
  // si la consulta falla se usa el último nombre conocido en vez de dejarlo vacío.
  const ahoraN = Date.now();
  const faltan = clientes.filter(c => { const h = _nombresClienteCache.get(c.clienteId); return !(h && ahoraN - h.at < NOMBRES_CLIENTE_CACHE_MS); }).map(c => c.clienteId);
  if (faltan.length) {
    try {
      const datos = await loyverseGet(env, "/customers", { customer_ids: faltan.join(",") });
      (datos.customers || []).forEach(c => { if (c.name) _nombresClienteCache.set(c.id, { nombre: c.name, at: ahoraN }); });
    } catch (e) {
      await logMsg(env, "⚠️ No se pudieron resolver nombres de clientes en fiados_resumen: " + e.message);
    }
  }
  clientes.forEach(c => { const h = _nombresClienteCache.get(c.clienteId); c.nombre = h ? h.nombre : null; });
  clientes.sort((a, b) => String(a.fiadoMasAntiguo || "").localeCompare(String(b.fiadoMasAntiguo || "")));
  return { clientes };
}

// Historial completo de movimientos (fiados nuevos + abonos) de UN cliente, con saldo corriente
// — se arma a partir de las mismas tablas fiados/pagos_fiado, se pide solo bajo demanda.
async function repFiadosHistorialCliente(env, clienteId) {
  if (!clienteId) throw new Error("Falta cliente_id");
  const { results: fiados } = await env.DB.prepare(
    "SELECT id, monto_total, fecha_hora, receipt_id_loyverse FROM fiados WHERE cliente_id = ? ORDER BY fecha_hora ASC").bind(clienteId).all();
  const { results: pagos } = await env.DB.prepare(
    "SELECT fiado_id, monto, fecha_hora, metodo_pago, receipt_id_loyverse_abono FROM pagos_fiado WHERE cliente_id = ? ORDER BY fecha_hora ASC").bind(clienteId).all();
  const movimientos = [];
  fiados.forEach(f => movimientos.push({ fechaHora: f.fecha_hora, tipo: "fiado", monto: f.monto_total, ticket: f.receipt_id_loyverse, fiadoId: f.id }));
  pagos.forEach(p => movimientos.push({ fechaHora: p.fecha_hora, tipo: "abono_" + p.metodo_pago, monto: -p.monto, ticket: p.receipt_id_loyverse_abono, fiadoId: p.fiado_id }));
  movimientos.sort((a, b) => String(a.fechaHora).localeCompare(String(b.fechaHora)));
  let saldo = 0;
  movimientos.forEach(m => { saldo = Math.round((saldo + m.monto) * 100) / 100; m.saldo = saldo; });
  return { saldoActual: saldo, movimientos };
}

// Fiados que quedaron sin cliente asignado (el cajero olvidó asignar/crear el Cliente en
// Loyverse al fiar) — para reconciliar a mano con fiados_asignar_cliente.
async function repFiadosSinCliente(env) {
  const { results: filas } = await env.DB.prepare(
    "SELECT id, receipt_id_loyverse, monto_total, fecha_hora FROM fiados WHERE cliente_id IS NULL AND estado = 'abierto' ORDER BY fecha_hora ASC").all();
  if (!filas.length) return { fiados: filas };
  // El monto y la boleta solos no alcanzan para identificar a quién pertenece un fiado
  // huérfano — se agregan sus líneas (qué se compró) para que el frontend pueda mostrarlas al
  // reconciliar. Una sola consulta extra con IN(...), agrupada en JS — la lista de fiados sin
  // cliente es chica por naturaleza (son excepciones, no el flujo normal).
  const ids = filas.map(f => f.id);
  const placeholders = ids.map(() => "?").join(",");
  const { results: lineas } = await env.DB.prepare(
    `SELECT id, fiado_id, sku, producto_nombre, cantidad, precio_unitario FROM fiados_lineas WHERE fiado_id IN (${placeholders})`
  ).bind(...ids).all();
  const lineasPorFiado = {};
  lineas.forEach(l => { (lineasPorFiado[l.fiado_id] = lineasPorFiado[l.fiado_id] || []).push(l); });
  filas.forEach(f => { f.lineas = lineasPorFiado[f.id] || []; });
  return { fiados: filas };
}

// Diagnóstico de solo lectura (uso interno, una sola vez durante la configuración): muestra los
// payment_type_id reales de la cuenta para poder guardarlos con fiados_configurar sin adivinar.
async function repFiadosDiagnosticoPaymentTypes(env) {
  const datos = await loyverseGet(env, "/payment_types", {});
  return { paymentTypes: datos.payment_types || datos };
}

// costo, categoría, código de barras, IVA. Nunca toca `stock` (eso lo maneja el
// webhook de inventario) ni `proveedor`/`sector` (campos propios de la app).
async function aplicarCambiosItems(env, items) {
  if (!items || !items.length) return 0;

  const categorias = await loyverseGetAll(env, "/categories", "categories");
  const mapaCategorias = {};
  categorias.forEach(c => { mapaCategorias[c.id] = c.name; });

  let ivaTaxId = null;
  try { ivaTaxId = await obtenerIvaTaxId(env); } catch (e) { /* no bloquea */ }

  let actualizados = 0;
  for (const it of items) {
    const v = (it.variants && it.variants[0]) ? it.variants[0] : null;
    if (!v || !v.sku) continue;

    let precio = v.default_price;
    if (v.stores && v.stores[0] && v.stores[0].price != null) precio = v.stores[0].price;
    const peso = !!(it.sold_by_weight || it.soldByWeight);
    const conIva = ivaTaxId ? (Array.isArray(it.tax_ids) && it.tax_ids.includes(ivaTaxId)) : false;

    await run(env,
      `INSERT INTO productos (sku, id_loyverse, variant_id, nombre, categoria, barcode, precio, costo, sold_by_weight, track_stock, con_iva, imagen_url)
       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
       ON CONFLICT(sku) DO UPDATE SET
         id_loyverse=excluded.id_loyverse, variant_id=excluded.variant_id, nombre=excluded.nombre,
         categoria=excluded.categoria, barcode=excluded.barcode, precio=excluded.precio,
         costo=excluded.costo, sold_by_weight=excluded.sold_by_weight,
         track_stock=excluded.track_stock, con_iva=excluded.con_iva, imagen_url=excluded.imagen_url`,
      v.sku, it.id, v.variant_id, it.item_name, mapaCategorias[it.category_id] || "SIN CATEGORÍA",
      v.barcode || "", precio || 0, v.cost || 0, peso ? 1 : 0, it.track_stock ? 1 : 0, conIva ? 1 : 0, it.image_url || null);
    actualizados++;
  }
  return actualizados;
}

// Punto de entrada: recibe el POST crudo de Loyverse, valida la clave de la URL,
// evita reprocesar duplicados, y delega según el tipo de evento.
async function manejarWebhookLoyverse(request, env, url) {
  if (!claveWebhookValida(env, url)) return json({ ok: false, error: "Clave inválida" }, 401);

  const rawBody = await request.text();
  let evento;
  try { evento = JSON.parse(rawBody); } catch (e) { return json({ ok: false, error: "JSON inválido" }, 400); }

  const tipo = evento.type || evento.event_type || "desconocido";
  const eventId = evento.id || evento.event_id || (tipo + ":" + (evento.created_at || Date.now()));

  if (await eventoYaProcesado(env, eventId)) {
    return json({ ok: true, ignorado: true, motivo: "evento ya procesado" });
  }

  const resultado = { tipo, procesados: 0 };
  try {
    if (tipo === "inventory_levels.update" && evento.inventory_levels) {
      resultado.procesados = await aplicarCambiosInventario(env, evento.inventory_levels);
    } else if (tipo === "items.update" && evento.items) {
      resultado.procesados = await aplicarCambiosItems(env, evento.items);
    } else if (tipo === "receipts.update" && evento.receipts) {
      // aplicarVentas (tabla ventas) y procesarFiadosDeReceipts (tablas fiados/fiados_lineas)
      // son independientes entre sí — solo LEEN evento.receipts, cada una escribe en sus propias
      // tablas — así que corren en paralelo en vez de una tras otra. Pedido explícito: que un
      // cobro con "Otros" en Loyverse aparezca lo antes posible en la webapp de Fiados.
      const [procesados] = await Promise.all([
        aplicarVentas(env, evento.receipts),
        procesarFiadosDeReceipts(env, evento.receipts)
      ]);
      resultado.procesados = procesados;
    } else {
      resultado.noManejado = true; // tipo recibido pero sin handler todavía (se registra igual)
    }
    if (resultado.procesados > 0) await marcarCatalogoActualizado(env, tipo === "inventory_levels.update" || (tipo === "receipts.update" && soloVentasNuevas(evento.receipts)));
  } finally {
    await marcarEventoProcesado(env, eventId, tipo);
  }

  return json({ ok: true, ...resultado });
}

// ============================================================
//  MÍNIMO DE PEDIDO / EMPAQUE MANUAL POR PRODUCTO — mismo código que
//  Marín 376 (config_multiplo_producto / guardar_multiplo_producto):
//  multiplo = mínimo de pedido en UNIDADES (pisa el fmt automático del
//  frontend); empaque = cuántas unidades trae 1 caja/display; palabra =
//  cómo se llama el pack ("caja"/"display").
// ============================================================
async function accionGuardarMultiploProducto(env, payload) {
  const sku = String((payload && payload.sku) || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const multiplo = Math.round(Number((payload && payload.multiplo) || 0));
  const empaque = Math.round(Number((payload && payload.empaque) || 0));
  const palabra = String((payload && payload.palabra) || "").trim().toLowerCase().slice(0, 30);
  if (multiplo > 0 || empaque > 0) {
    await run(env,
      `INSERT INTO config_multiplo_producto (sku, multiplo, empaque, palabra, actualizado_en) VALUES (?,?,?,?,?)
       ON CONFLICT(sku) DO UPDATE SET multiplo=excluded.multiplo, empaque=excluded.empaque, palabra=excluded.palabra, actualizado_en=excluded.actualizado_en`,
      sku, multiplo, empaque > 0 ? empaque : null, (empaque > 0 && palabra) ? palabra : null, fechaHoraDDMMAAAA());
  } else {
    await run(env, "DELETE FROM config_multiplo_producto WHERE sku = ?", sku);
  }
  return { sku, multiplo: multiplo > 0 ? multiplo : null, empaque: empaque > 0 ? empaque : null, palabra: (empaque > 0 && palabra) ? palabra : null };
}

async function obtenerMultiplosProducto(env) {
  const { results } = await env.DB.prepare("SELECT sku, multiplo, empaque, palabra FROM config_multiplo_producto").all();
  const multiplos = {}, empaques = {}, palabras = {};
  (results || []).forEach(r => {
    if (r.multiplo) multiplos[r.sku] = r.multiplo;
    if (r.empaque) empaques[r.sku] = r.empaque;
    if (r.palabra) palabras[r.sku] = r.palabra;
  });
  return { multiplos, empaques, palabras };
}

// ============================================================
//  "YA PEDIDO A X" (Armar pedido) — al confirmar un pedido (copiar a
//  WhatsApp) se guarda una fila por producto con estado='confirmado'; al
//  recibir la mercadería (Recepción) pasa a 'recibido' sin borrarse, para
//  que quede como historial real. pedidos_pendientes.sku NO es PK única en
//  Argomedo (a diferencia de Marín), así que un mismo sku puede tener varias
//  filas confirmadas si se pidió más de una vez sin recibir — se usa
//  siempre la más reciente (MAX(id)) para saber qué mostrar.
// ============================================================
async function accionMarcarPedidoRealizado(env, payload) {
  payload = payload || {};
  const items = Array.isArray(payload.items) ? payload.items : [];
  if (!items.length) throw new Error("No hay productos en el pedido a marcar");
  const fecha = fechaHoraDDMMAAAA();
  let marcados = 0;
  const omitidos = [];
  // Fila por fila, con su propio try/catch (portado de Marín 376, Fase 2) — sin esto,
  // una sola fila con un problema puntual (ej. un valor raro) tiraba toda la excepción
  // hacia arriba y el usuario perdía el pedido ENTERO en el toast de error, aunque la
  // mayoría de las filas ya se hubieran guardado bien en D1 antes de la que falló.
  for (const it of items) {
    const sku = String((it && it.sku) || "").trim();
    const cantidad = Number(it && it.cantidad) || 0;
    if (!sku || cantidad <= 0) continue;
    try {
      await run(env,
        "INSERT INTO pedidos_pendientes (fecha, sku, barcode, producto, proveedor, cantidad, estado) VALUES (?,?,?,?,?,?,'confirmado')",
        fecha, sku, String((it && it.barcode) || ""), String((it && it.producto) || ""), String((it && it.proveedor) || ""), cantidad);
      marcados++;
    } catch (e) {
      omitidos.push({ sku, error: e.message });
      try { await logMsg(env, "⚠️ No se pudo guardar " + (it.producto || sku) + " en el pedido: " + e.message); } catch (e2) { /* logMsg no crítico */ }
    }
  }
  const out = { marcados };
  if (omitidos.length) out.omitidos = omitidos;
  return out;
}

// Mapa sku → {proveedor,cantidad,fecha} con lo último confirmado (sin recibir
// todavía) de cada producto — se manda junto al catálogo, mismo patrón que
// obtenerMultiplosProducto.
async function obtenerPedidosPendientesPorSku(env) {
  const { results } = await env.DB.prepare(
    // (JOIN con el MAX(id) por sku en vez de columnas sueltas junto a MAX(): igual en D1 y en Postgres/Supabase)
    "SELECT p.sku, p.proveedor, p.cantidad, p.fecha FROM pedidos_pendientes p " +
    "JOIN (SELECT MAX(id) AS id FROM pedidos_pendientes WHERE estado = 'confirmado' GROUP BY sku) m ON m.id = p.id"
  ).all();
  const map = {};
  (results || []).forEach(r => { map[r.sku] = { proveedor: r.proveedor, cantidad: r.cantidad, fecha: r.fecha }; });
  return map;
}

// ============================================================
//  PRÉSTAMOS DE MERCADERÍA (portado de Marín 376) — un préstamo mueve stock real en
//  Loyverse en el momento de registrarlo (no espera a la devolución), igual que una
//  merma o una recepción, así el stock que la app muestra siempre refleja lo que
//  físicamente hay en el local. La tabla `prestamos` (creada en asegurarTablas) es el
//  "libro de deudas": qué salió/entró, con quién, y si ya se devolvió. Al marcar
//  devuelto se revierte el MISMO movimiento (si salió, vuelve a entrar; si entró,
//  vuelve a salir) — se asume devolución del mismo producto y cantidad exacta.
//  El nombre del socio ("Marín 376") se fija en el frontend (ver plan §6, renombre de
//  Préstamos) — acá la tabla es neutra respecto a esa etiqueta.
// ============================================================
const SUCURSAL_PRESTAMO_FIJA = "Marín 376";

// direccion: "salida" = Los Cumpas le presta a Marín 376 (sale stock de acá, sumar
// cuando vuelva). "entrada" = Marín 376 le presta a Los Cumpas (entra stock acá,
// restar cuando se devuelva).
async function accionRegistrarPrestamo(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const direccion = payload.direccion === "entrada" ? "entrada" : "salida";
  const cantidad = Number(payload.cantidad);
  if (!cantidad || cantidad <= 0) throw new Error("Cantidad inválida");

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + sku);
  const unidad = it.sold_by_weight ? "kg" : "un";

  // Si falta costo, se guarda el que escriba el usuario a mano (no persiste en
  // Loyverse desde acá — un préstamo sin costo cargado normalmente significa que el
  // producto nunca lo tuvo; se deja para editarlo desde la Ficha del producto).
  const costoManual = Number(payload.costoManual);
  const costoUnit = it.costo || (costoManual > 0 ? costoManual : 0);
  const costoTotal = Math.round(cantidad * costoUnit);
  const fecha = fechaHoraDDMMAAAA();
  const sucursal = SUCURSAL_PRESTAMO_FIJA;

  const insertRes = await run(env,
    `INSERT INTO prestamos (fecha, sucursal, direccion, sku, producto, cantidad, unidad, costo_unitario, costo_total, estado, responsable, nota)
     VALUES (?,?,?,?,?,?,?,?,?,'pendiente',?,?)`,
    fecha, sucursal, direccion, sku, it.nombre, cantidad, unidad, costoUnit, costoTotal,
    payload.responsable || "", payload.nota || "");

  const out = {
    id: insertRes.meta.last_row_id, fecha, sucursal, direccion, sku, nombre: it.nombre,
    cantidad, unidad, costoUnitario: costoUnit, costoTotal, estado: "pendiente"
  };

  // "salida" (le prestamos al socio) → sale stock de acá, igual que una merma/venta.
  // "entrada" (el socio nos presta) → entra stock acá, igual que una recepción.
  try {
    const res = await sumarStockLoyverse(env, it, direccion === "salida" ? -cantidad : cantidad);
    if (res.ok) out.nuevoStock = res.despues;
    else out.avisoStock = "⚠️ No se pudo ajustar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
  } catch (e) {
    out.avisoStock = "⚠️ No se pudo ajustar el stock en Loyverse. Revísalo a mano.";
  }

  return out;
}

// Devuelve el préstamo: revierte el movimiento de stock original. Mismo producto,
// misma cantidad exacta — si "salida" restó al registrar, la devolución suma; si
// "entrada" sumó, la devolución resta.
async function accionDevolverPrestamo(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del préstamo");
  const prestamo = await get(env, "SELECT * FROM prestamos WHERE id = ?", id);
  if (!prestamo) throw new Error("Préstamo no encontrado");
  if (prestamo.estado === "devuelto") return { id, yaEstaba: true };

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", prestamo.sku);
  const out = { id, sku: prestamo.sku, nombre: prestamo.producto, estado: "devuelto" };

  if (it) {
    try {
      const res = await sumarStockLoyverse(env, it, prestamo.direccion === "salida" ? prestamo.cantidad : -prestamo.cantidad);
      if (res.ok) out.nuevoStock = res.despues;
      else out.avisoStock = "⚠️ No se pudo ajustar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
    } catch (e) {
      out.avisoStock = "⚠️ No se pudo ajustar el stock en Loyverse. Revísalo a mano.";
    }
  } else {
    out.avisoStock = "⚠️ El producto ya no existe en el catálogo — no se pudo ajustar el stock.";
  }

  await run(env, "UPDATE prestamos SET estado = 'devuelto', fecha_devolucion = ? WHERE id = ?", fechaHoraDDMMAAAA(), id);
  return out;
}

async function repHistorialPrestamos(env, limite) {
  const { results: rows } = await env.DB.prepare("SELECT * FROM prestamos ORDER BY id DESC LIMIT ?").bind(limite || 100).all();
  const pendientes = rows.filter(r => r.estado === "pendiente");
  return {
    prestamos: rows.map(r => ({
      id: r.id, fecha: r.fecha, sucursal: r.sucursal, direccion: r.direccion, sku: r.sku,
      producto: r.producto, cantidad: r.cantidad, unidad: r.unidad, costoUnitario: r.costo_unitario,
      costoTotal: r.costo_total, estado: r.estado, fechaDevolucion: r.fecha_devolucion,
      responsable: r.responsable, nota: r.nota
    })),
    resumen: {
      totalPendientes: pendientes.length,
      valorPendienteSalidas: pendientes.filter(r => r.direccion === "salida").reduce((s, r) => s + (r.costo_total || 0), 0),
      valorPendienteEntradas: pendientes.filter(r => r.direccion === "entrada").reduce((s, r) => s + (r.costo_total || 0), 0)
    }
  };
}

// ============================================================
//  MAPEO DE CATEGORÍAS (portado de Marín 376, adaptado a que el proveedor "real" de
//  Argomedo es productos.proveedor TEXT — proveedor_id es el FK nuevo en paralelo,
//  ver §4 del plan "modelo dual"). "sin_proveedor" mira la columna TEXT, que es la
//  que de verdad usa el resto de la app hoy (Recepción, Crear producto, etc.).
// ============================================================
async function repCategoriasResumen(env) {
  const { results: categorias } = await env.DB.prepare(
    "SELECT categoria, COUNT(*) AS total, " +
    "SUM(CASE WHEN proveedor IS NULL OR TRIM(proveedor)='' OR proveedor='SIN PROVEEDOR' THEN 1 ELSE 0 END) AS sin_proveedor, " +
    "SUM(CASE WHEN sector IS NULL OR TRIM(sector)='' THEN 1 ELSE 0 END) AS sin_sector, " +
    "MAX(nombre) AS ejemplo FROM productos " +
    "WHERE categoria IS NOT NULL AND TRIM(categoria) != '' " +
    "GROUP BY categoria ORDER BY total DESC"
  ).all();
  const desglose = await get(env,
    "SELECT " +
    "SUM(CASE WHEN categoria IS NULL OR TRIM(categoria)='' THEN 1 ELSE 0 END) AS sin_categoria, " +
    "SUM(CASE WHEN sector IS NULL OR TRIM(sector)='' THEN 1 ELSE 0 END) AS sin_sector, " +
    "SUM(CASE WHEN proveedor IS NULL OR TRIM(proveedor)='' OR proveedor='SIN PROVEEDOR' THEN 1 ELSE 0 END) AS sin_proveedor, " +
    "COUNT(*) AS total FROM productos");
  return { categorias, total: categorias.length, desglose };
}

// Lista los productos de UNA categoría de Loyverse, para el modo "seleccionar dentro
// de la categoría" de Mapeo de categorías (ej. una categoría mezclada con productos de
// varios proveedores: acá se ven todos para marcar solo los que correspondan a cada uno).
async function repCategoriaProductos(env, categoria) {
  const { results: productos } = await env.DB.prepare(
    "SELECT sku, nombre, id_loyverse, proveedor, sector FROM productos WHERE categoria = ? ORDER BY nombre LIMIT 2000"
  ).bind(categoria).all();
  const skus = productos.map(p => p.sku);
  const adicionalesPorSku = {};
  // D1 limita cuántos parámetros puede llevar una sola sentencia (~100) — se trocea
  // en lotes de 90 SKUs por consulta, mismo fix que ya tiene Marín para esto.
  const LOTE = 90;
  for (let i = 0; i < skus.length; i += LOTE) {
    const parte = skus.slice(i, i + LOTE);
    if (!parte.length) continue;
    const { results: filas } = await env.DB.prepare(
      "SELECT pe.sku, pv.nombre FROM producto_proveedor_extra pe JOIN proveedores pv ON pv.id = pe.proveedor_id " +
      "WHERE pe.sku IN (" + parte.map(() => "?").join(",") + ")"
    ).bind(...parte).all();
    filas.forEach(f => { (adicionalesPorSku[f.sku] = adicionalesPorSku[f.sku] || []).push(f.nombre); });
  }
  productos.forEach(p => { p.proveedores_adicionales = adicionalesPorSku[p.sku] || []; });
  return { productos, total: productos.length };
}

// POST { action:'mapear_categoria', payload:{categoria,proveedor,sector,skus?} } → asigna
// proveedor y/o sector a TODOS los productos de una categoría de Loyverse de una sola vez
// (o solo a los `skus` indicados, para categorías mezcladas). Nunca pisa un proveedor/
// sector que un producto ya tenga — solo rellena lo que le falte. También aprende el
// patrón (categoría→proveedor/sector) para que clasificar_producto lo reuse sin IA.
async function accionMapearCategoria(env, payload) {
  const categoria = String((payload && payload.categoria) || "").trim();
  if (!categoria) throw new Error("Falta la categoría");
  const proveedor = payload && payload.proveedor ? String(payload.proveedor).trim() : null;
  const sector = payload && payload.sector ? String(payload.sector).trim() : null;
  if (!proveedor && !sector) throw new Error("Indica al menos un proveedor o un sector para esta categoría");
  let proveedorId = null;
  if (proveedor) {
    await run(env, "INSERT OR IGNORE INTO proveedores (nombre) VALUES (?)", proveedor);
    const prov = await get(env, "SELECT id FROM proveedores WHERE nombre = ?", proveedor);
    proveedorId = prov ? prov.id : null;
  }
  if (sector) await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", sector);

  const skusTodos = Array.isArray(payload && payload.skus) ? payload.skus.map(String).filter(Boolean) : null;
  const where = skusTodos && skusTodos.length
    ? `categoria = ? AND sku IN (${skusTodos.map(() => "?").join(",")})`
    : "categoria = ?";
  const params = skusTodos && skusTodos.length ? [categoria, ...skusTodos] : [categoria];

  let cambiados = 0;
  if (proveedor) {
    const { meta } = await run(env, `UPDATE productos SET proveedor = ? WHERE ${where} AND (proveedor IS NULL OR TRIM(proveedor)='' OR proveedor='SIN PROVEEDOR')`, proveedor, ...params);
    cambiados += (meta && meta.changes) || 0;
  }
  if (sector) {
    const { meta } = await run(env, `UPDATE productos SET sector = ? WHERE ${where} AND (sector IS NULL OR TRIM(sector)='')`, sector, ...params);
    cambiados += (meta && meta.changes) || 0;
  }

  // Aprendizaje por patrón solo tiene sentido para "toda la categoría" — una selección
  // parcial ensuciaría la próxima categoría completa que se intente mapear de un tirón.
  if (!skusTodos) {
    const patron = categoria.toUpperCase();
    await run(env,
      "INSERT INTO producto_clasificacion_aprendida (patron, proveedor_id, sector, actualizado_en) VALUES (?,?,?,?) " +
      "ON CONFLICT(patron) DO UPDATE SET " +
      "proveedor_id = COALESCE(excluded.proveedor_id, producto_clasificacion_aprendida.proveedor_id), " +
      "sector = COALESCE(excluded.sector, producto_clasificacion_aprendida.sector), actualizado_en = excluded.actualizado_en",
      patron, proveedorId, sector, fechaHoraDDMMAAAA());
  }

  return { categoria, proveedor, sector, productosActualizados: cambiados };
}

// POST { action:'guardar_clasificacion', payload:{patron,proveedor,sector} } → guarda
// (o actualiza) un patrón aprendido a mano, sin pasar por Mapeo de categorías — no
// necesita IA, es un INSERT directo.
// Guarda la confirmación o corrección del usuario como patrón aprendido (mismo
// contrato que Marín 376: proveedor_id directo, no nombre) — así no vuelve a hacer
// falta IA la próxima vez que aparezca este mismo producto o categoría.
async function accionGuardarClasificacion(env, payload) {
  const patron = String((payload && payload.patron) || "").trim().toUpperCase();
  if (!patron) throw new Error("Falta el patrón (nombre de producto o categoría) a guardar");
  const sector = String((payload && payload.sector) || "").trim().toUpperCase();
  if (!sector) throw new Error("Falta el sector");
  await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", sector);
  const proveedorId = payload && payload.proveedor_id != null && payload.proveedor_id !== "" ? Number(payload.proveedor_id) : null;
  if (proveedorId != null) {
    const existe = await get(env, "SELECT id FROM proveedores WHERE id = ?", proveedorId);
    if (!existe) throw new Error("El proveedor indicado no existe");
  }
  await run(env,
    "INSERT INTO producto_clasificacion_aprendida (patron, proveedor_id, sector, actualizado_en) VALUES (?,?,?,?) " +
    "ON CONFLICT(patron) DO UPDATE SET proveedor_id = excluded.proveedor_id, sector = excluded.sector, actualizado_en = excluded.actualizado_en",
    patron, proveedorId, sector, fechaHoraDDMMAAAA());
  return { patron, proveedor_id: proveedorId, sector };
}

// ============================================================
//  FUNCIONES QUE DEPENDEN DE APIS EXTERNAS (portadas de Marín 376, Fase 1 — ver plan
//  §7). El código queda completo y funcional; NO van a andar hasta que el dueño cargue
//  los secretos correspondientes en Cloudflare (wrangler secret put ...). El dispatcher
//  comprueba el secreto ANTES de llamar a cada una (ver ?action=capacidades más abajo)
//  y devuelve {ok:false, codigo:'FALTA_SECRETO'} en vez de dejar que la función misma
//  tire una excepción sin secreto.
// ============================================================

// OCR de facturas (foto → productos vía Claude) y el módulo "Calculadora de precios"
// completo fueron eliminados a pedido del dueño — Marín Pedidos ya no tiene ninguno de
// los dos (Fase 2: el cálculo de precio ahora vive como widget embebido — PriceCalc/
// PcWidget — dentro de Ficha de producto, Crear producto y Recepción).

// Busca fotos de empaque/producto candidatas para un nombre, vía Searlo (motor de
// búsqueda tipo Google, sin IA). Secreto: SEARLO_API_KEY.
async function accionBuscarImagenProducto(env, payload) {
  requiereSecreto(env, "SEARLO_API_KEY", "cuenta gratis en searlo.tech, wrangler secret put SEARLO_API_KEY");
  const nombre = payload && payload.nombre;
  if (!nombre) throw new Error("Falta el nombre del producto");

  const query = nombre + " producto empaque";
  let res;
  try {
    res = await fetch("https://api.searlo.tech/api/v1/search/images?q=" + encodeURIComponent(query), {
      headers: { "x-api-key": env.SEARLO_API_KEY }
    });
  } catch (e) {
    throw new Error("No se pudo conectar con Searlo: " + e.message);
  }
  if (!res.ok) {
    const errTxt = await res.text().catch(() => "");
    throw new Error("Searlo no pudo buscar la imagen (" + res.status + "): " + errTxt.slice(0, 200));
  }
  const data = await res.json();
  // La documentación de Searlo muestra dos formas de respuesta según la página — a veces
  // "images"/"results" (lista plana), a veces "items" anidado como {image:{src,...}}. Se
  // prueban las dos.
  const planos = data.results || data.images || [];
  const anidados = (data.items || []).map(it => ({
    url: (it.image && (it.image.src || it.image.url)) || it.link || "",
    fuente: it.source || it.domain || it.title || ""
  }));
  const items = planos.length ? planos : anidados;
  const candidatos = items.map(it => ({
    url: it.url || it.imageUrl || it.image_url || it.link || it.thumbnailUrl || "",
    fuente: it.source || it.domain || it.title || ""
  })).filter(c => c.url && /^https?:\/\//.test(c.url)).slice(0, 4);

  return { candidatos };
}

// Quita el fondo de una foto (base64) con remove.bg, pidiendo el recorte con
// transparencia real (canal alpha) — el fondo blanco/sombra se aplican después en el
// celular (mismo criterio que Marín 376: el Worker solo recorta, no decora). Es un paso
// SEPARADO de subir_imagen_producto: esto solo devuelve un preview; el usuario decide si
// lo aplica. Secreto: REMOVEBG_API_KEY.
async function accionQuitarFondoProducto(env, payload) {
  const imageBase64 = payload && payload.image_base64;
  if (!imageBase64) throw new Error("Falta la foto a procesar");
  // 1) Cloudflare Images (gratis, IA de segmentación). 2) Si falla y todavía hay clave de remove.bg (cierra el 1-dic-2026), ese respaldo.
  let falloCloudflare = null;
  try { return await quitarFondoConCloudflare(env, imageBase64); } catch (e) { falloCloudflare = e; }
  if (!env.REMOVEBG_API_KEY) throw falloCloudflare;
  try { return await quitarFondoConRemoveBg(env, payload); }
  catch (e) { throw new Error(falloCloudflare.message + " | respaldo remove.bg: " + e.message); }
}
async function quitarFondoConRemoveBg(env, payload) {
  requiereSecreto(env, "REMOVEBG_API_KEY", "wrangler secret put REMOVEBG_API_KEY");
  const imageBase64 = payload && payload.image_base64;
  if (!imageBase64) throw new Error("Falta la foto a procesar");

  let rbgRes;
  try {
    rbgRes = await fetch("https://api.remove.bg/v1.0/removebg", {
      method: "POST",
      headers: { "X-Api-Key": env.REMOVEBG_API_KEY, "Content-Type": "application/json" },
      body: JSON.stringify({
        image_file_b64: imageBase64, size: "auto", format: "png",
        type: "product", semitransparency: true
      })
    });
  } catch (e) {
    throw new Error("No se pudo conectar con remove.bg: " + e.message);
  }
  if (!rbgRes.ok) {
    let detalle = "";
    try {
      const errJson = await rbgRes.json();
      detalle = (errJson && errJson.errors && errJson.errors[0] && errJson.errors[0].title) || "";
    } catch (e) { /* respuesta no era JSON */ }
    if (rbgRes.status === 402) throw new Error("Se acabaron los créditos gratis de remove.bg este mes");
    if (rbgRes.status === 403) throw new Error("La API key de remove.bg no es válida");
    throw new Error("remove.bg rechazó la imagen (" + rbgRes.status + "): " + (detalle || "error desconocido"));
  }

  const resultBuffer = await rbgRes.arrayBuffer();
  if (resultBuffer.byteLength > 5 * 1024 * 1024) throw new Error("La imagen procesada quedó demasiado pesada");
  const bytes = new Uint8Array(resultBuffer);
  let binaryStr = "";
  const CHUNK = 8192;
  for (let i = 0; i < bytes.length; i += CHUNK) {
    binaryStr += String.fromCharCode.apply(null, bytes.subarray(i, i + CHUNK));
  }
  return { image_base64: btoa(binaryStr), content_type: "image/png" };
}

// Sube al producto en Loyverse la imagen que el usuario eligió (URL sugerida o bytes
// directos de la galería / de quitar_fondo_producto). Solo necesita LOYVERSE_API_TOKEN,
// que ya está configurado — no requiere un secreto nuevo.
async function accionSubirImagenProducto(env, payload) {
  const sku = payload && payload.sku;
  const imageUrl = payload && payload.image_url;
  const imageBase64Directo = payload && payload.image_base64;
  if (!sku) throw new Error("Falta el sku del producto");
  if (!imageUrl && !imageBase64Directo) throw new Error("Falta la imagen elegida");
  const producto = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!producto || !producto.id_loyverse) throw new Error("Producto sin id de Loyverse — sincroniza el catálogo primero");

  let imageBytes, contentType;
  if (imageBase64Directo) {
    const binaryStr = atob(imageBase64Directo);
    const bytes = new Uint8Array(binaryStr.length);
    for (let i = 0; i < binaryStr.length; i++) bytes[i] = binaryStr.charCodeAt(i);
    imageBytes = bytes.buffer;
    contentType = (payload && payload.content_type) || "image/jpeg";
  } else {
    let imgRes;
    try { imgRes = await fetch(imageUrl); } catch (e) { throw new Error("No se pudo descargar la imagen: " + e.message); }
    if (!imgRes.ok) throw new Error("No se pudo descargar la imagen (código " + imgRes.status + ") — prueba con otra");
    imageBytes = await imgRes.arrayBuffer();
    if (imageBytes.byteLength > 5 * 1024 * 1024) throw new Error("La imagen pesa más de 5MB — elige otra de las sugeridas");
    contentType = imgRes.headers.get("content-type") || (/\.png(\?|$)/i.test(imageUrl) ? "image/png" : "image/jpeg");
  }

  let uploadRes;
  try {
    uploadRes = await fetch(LOYVERSE_API + "/items/" + producto.id_loyverse + "/image", {
      method: "POST",
      headers: { "Authorization": "Bearer " + env.LOYVERSE_API_TOKEN, "Content-Type": contentType },
      body: imageBytes
    });
  } catch (e) { throw new Error("No se pudo conectar con Loyverse: " + e.message); }
  if (!uploadRes.ok) {
    const errTxt = await uploadRes.text().catch(() => "");
    throw new Error("Loyverse rechazó la imagen (" + uploadRes.status + "): " + errTxt.slice(0, 200));
  }

  await new Promise(r => setTimeout(r, 900));
  const verificado = await loyverseGet(env, "/items/" + producto.id_loyverse, {});
  const imagenNueva = verificado && verificado.image_url;
  if (!imagenNueva) {
    throw new Error("Loyverse aceptó la imagen pero todavía no se confirma — puede tardar unos segundos. Revisa el producto directo en Loyverse en un momento.");
  }
  await run(env, "UPDATE productos SET imagen_url=? WHERE sku=?", imagenNueva, sku);
  return { imagen_url: imagenNueva };
}

// Sugiere proveedor+sector para UN producto (portado de Marín 376, contrato exacto:
// payload {nombre,categoria}, nunca sku — no escribe nada solo, el frontend decide si
// confirma con guardar_clasificacion). Dos niveles: primero busca en
// producto_clasificacion_aprendida por patrón exacto (nombre o categoría, gratis, sin
// IA); si no encuentra nada, cae a IA (Claude — requiere ANTHROPIC_API_KEY; el
// dispatcher ya comprobó el secreto antes de llegar hasta acá cuando no hay patrón).
async function accionClasificarProducto(env, payload) {
  const nombreProducto = String((payload && payload.nombre) || "").trim();
  const categoriaLoyverse = String((payload && payload.categoria) || "").trim();
  if (!nombreProducto) throw new Error("Falta el nombre del producto");

  const patronProducto = nombreProducto.toUpperCase();
  const patronCategoria = categoriaLoyverse.toUpperCase();

  let aprendido = await get(env, "SELECT proveedor_id, sector FROM producto_clasificacion_aprendida WHERE patron = ?", patronProducto);
  if (!aprendido && patronCategoria) {
    aprendido = await get(env, "SELECT proveedor_id, sector FROM producto_clasificacion_aprendida WHERE patron = ?", patronCategoria);
  }
  if (aprendido) {
    const prov = aprendido.proveedor_id ? await get(env, "SELECT id, nombre FROM proveedores WHERE id = ?", aprendido.proveedor_id) : null;
    return { proveedor: prov ? prov.nombre : null, proveedor_id: prov ? prov.id : null, sector: aprendido.sector, confianza: "alta", origen: "aprendido" };
  }

  // Sin patrón aprendido — recién acá hace falta IA (no antes, para no bloquear el
  // camino gratis con un secreto que la mayoría de las clasificaciones ni necesita).
  if (!hayIA(env)) throw new Error("Falta la clave de IA: agrega GEMINI_API_KEY en Supabase (Edge Functions → Secrets)");

  const { results: proveedoresRows } = await env.DB.prepare("SELECT id, nombre FROM proveedores ORDER BY nombre").all();
  const listaProveedores = proveedoresRows.map(p => p.nombre).join(", ");
  const { sectores: sectoresCombinados } = await catalogoProveedoresSectores(env);

  const prompt = `Eres un clasificador de productos de un minimarket chileno.
Producto: "${nombreProducto}"
Categoría actual en Loyverse: "${categoriaLoyverse || "(sin categoría)"}"

Proveedores conocidos: ${listaProveedores}
Sectores válidos: ${sectoresCombinados.join(", ")}

Responde SOLO JSON, sin texto adicional:
{"proveedor":"nombre exacto de la lista, o null si no se puede determinar","sector":"uno de los sectores válidos, o null si no se puede determinar","confianza":"alta"|"baja"}
Si solo puedes determinar uno de los dos, completa ese y deja el otro en null. Si no puedes determinar ninguno, deja ambos en null.
No inventes un proveedor que no esté en la lista ni un sector que no esté entre los válidos. No uses "OTROS" salvo que realmente corresponda.`;

const textoIA = await llamarIA(env, { prompt, maxTokens: 300, rapido: true });
  let out;
  try { out = jsonDeIA(textoIA); } catch (e) { throw new Error("No se pudo interpretar la respuesta de la IA"); }

  // Lo que la IA no sabe queda en null (la app lo deja para llenar a mano); ya no se rellena "OTROS" por defecto.
  const sectorSugerido = sectoresCombinados.includes(String(out.sector || "").toUpperCase()) ? String(out.sector).toUpperCase() : null;
  let proveedorSugerido = null, proveedorId = null;
  if (out.proveedor) {
    const match = proveedoresRows.find(p => String(p.nombre).trim().toUpperCase() === String(out.proveedor).trim().toUpperCase());
    if (match) { proveedorSugerido = match.nombre; proveedorId = match.id; }
  }
  const confianza = (out.confianza === "alta" && proveedorSugerido && sectorSugerido) ? "alta" : (proveedorSugerido || sectorSugerido) ? "media" : "baja";
  return { proveedor: proveedorSugerido, proveedor_id: proveedorId, sector: sectorSugerido, confianza, origen: "ia" };
}

// ============================================================
//  CATÁLOGO COMPACTO (D1 → frontend)
//  Se usa para cargar TODOS los productos una sola vez al abrir
//  la app (igual que Marín) y buscar después en el teléfono sin
//  gastar datos ni esperar al servidor en cada letra escrita.
//  Los nombres de campo van abreviados a propósito (ref, prov,
//  coste...) para que el JSON pese menos en 3G/4G.
// ============================================================
async function catalogoCompacto(env) {
  await asegurarTablas(env); // por si la columna con_iva u otra migración aún no se aplicó
  const { results } = await env.DB.prepare(
    `SELECT sku, nombre, categoria, proveedor, sector, barcode, precio, costo, stock, sold_by_weight, track_stock, con_iva, imagen_url
     FROM productos ORDER BY nombre`
  ).all();

  const [v7, v14, v30, v90] = await Promise.all([
    ventasPorSku(env, 7), ventasPorSku(env, 14), ventasPorSku(env, 30), ventasPorSku(env, 90)
  ]);

  // Proveedores EXTRA por sku (además del principal) — mapa sku -> [nombres], para
  // que Armar pedido pueda mostrar un producto bajo todos sus proveedores asignados.
  const { results: extrasRows } = await env.DB.prepare(
    "SELECT pe.sku, pv.nombre FROM producto_proveedor_extra pe JOIN proveedores pv ON pv.id = pe.proveedor_id"
  ).all();
  const extrasPorSku = {};
  extrasRows.forEach(r => { (extrasPorSku[r.sku] = extrasPorSku[r.sku] || []).push(r.nombre); });

  return results.map(p => ({
    ref: p.sku,
    nombre: p.nombre,
    cat: p.categoria || "",
    prov: p.proveedor || "SIN PROVEEDOR",
    provsExtra: extrasPorSku[p.sku] || [],
    sector: p.sector || "",
    barcode: p.barcode || "",
    precio: p.precio || 0,
    coste: p.costo || 0,
    imagen: p.imagen_url || "",
    stock: p.stock,
    peso: !!p.sold_by_weight,
    track: !!p.track_stock,
    iva: !!p.con_iva,
    v7: v7[p.sku] || 0,
    v14: v14[p.sku] || 0,
    v30: v30[p.sku] || 0,
    v90: v90[p.sku] || 0
  }));
}


// ============================================================
//  RECIBIR MERCADERÍA — registra el lote (con o sin fecha de
//  vencimiento), suma el stock en Loyverse, y opcionalmente
//  actualiza costo/precio. Todo en un solo paso desde la app.
// ============================================================
async function accionLoteNuevo(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU del producto");

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado en el catálogo local (sincroniza el catálogo si es reciente): " + sku);

  const cantidad = Number(payload.cantidad) || 0;
  // Bonificado (regalo del proveedor): suma stock pero NUNCA cambia costo ni precio del producto.
  const esBonif = !!payload.bonificado;
  const esCambio = !!payload.esCambio;   // reposición de un cambio con el proveedor: gratis, no toca costo/precio ni pedidos pendientes
  const precioNuevo = !esBonif && !esCambio && payload.precio != null && payload.precio !== "" ? Number(payload.precio) : null;
  const costoNuevo = !esBonif && !esCambio && payload.costo != null && payload.costo !== "" ? Number(payload.costo) : null;
  const nombreNuevoLote = String(payload.nombre || "").trim();
  const cambioNombreLote = nombreNuevoLote !== "" && nombreNuevoLote !== it.nombre;
  const proveedorNuevo = payload.proveedor != null ? String(payload.proveedor).trim() : null;
  const sectorNuevo = payload.sector != null ? String(payload.sector).trim() : null;

  // Cantidad 0 es válida SOLO si viene acompañada de un cambio de precio/costo/proveedor/
  // sector — permite editar esos campos de un producto ya creado sin recibir stock nuevo.
  if (cantidad <= 0 && precioNuevo == null && costoNuevo == null && proveedorNuevo == null && sectorNuevo == null && !cambioNombreLote) {
    throw new Error("Indica una cantidad recibida, o un cambio de precio/costo/proveedor/sector");
  }

  // PAN CASTAÑO y EVERCRISP no manejan vencimientos: se reciben solo por stock (sin fecha ni lote en Vencimientos).
  const sinVenc = ["PAN CASTAÑO", "EVERCRISP"].indexOf(String(it.categoria || "").trim().toUpperCase().replace(/\s+/g, " ")) >= 0;
  const fechaTxt = sinVenc ? "" : String(payload.fechaVencimiento || "").trim();
  const tieneFecha = fechaTxt !== "";
  if (tieneFecha && !parseFechaDDMMAAAA(fechaTxt)) throw new Error("Fecha de vencimiento inválida (usa DD/MM/AAAA)");

  const unidad = it.sold_by_weight ? "kg" : "un";
  const fechaIngreso = fechaDDMMAAAA();

  const out = {
    fecha: fechaIngreso, sku, nombre: it.nombre,
    categoria: it.categoria, unidad, cantidad, fechaVencimiento: fechaTxt, nuevoStock: null
  };

  // Los pasos de stock y de costo/precio son independientes entre sí (tablas y
  // llamadas a Loyverse distintas) — se lanzan en paralelo (portado de Marín 376,
  // Fase 2) en vez de uno tras otro, para no hacer esperar al que está recibiendo
  // mercadería el doble de lo necesario. Cada tarea escribe su propio aviso en una
  // variable LOCAL (no directo en out.avisoStock) para no pisarse si ambas fallan
  // a la vez; se combinan al final en el mismo orden que antes (stock primero).
  let avisoStockMsg = null, avisoPrecioMsg = null;
  let revertirLote = false;   // el stock NO se sumó en Loyverse: el lote recién creado se borra para poder repetir la recepción limpia

  const tareaStock = (async () => {
    if (cantidad <= 0) return;
    // 1) Registrar el lote de vencimiento (si trae fecha) — se guarda igual aunque no
    //    tenga fecha, para dejar rastro de la recepción, con estado "Sin fecha". Se
    //    omite por completo si no hubo recepción de stock (cantidad 0, solo edición
    //    de precio/costo), para no dejar lotes fantasma en la tabla de vencimientos.
    //    Con fecha, el estado/prioridad/acción/precio recomendado salen del motor de
    //    Marín 376 (calcularLote) en vez del "Pendiente" fijo que se usaba antes.
    let calc;
    if (tieneFecha) {
      const tablaVidaUtil = await getVidaUtilTabla(env);
      calc = await calcularLote(env, { categoria: it.categoria, fechaVencimiento: fechaTxt }, it, null, tablaVidaUtil);
    } else {
      calc = { estado: "Sin fecha", prioridad: "—", accion: "Sin vencimiento", precioRecomendado: null, costoUsado: null, costoOrigen: "" };
    }
    // Sin vencimientos (Pan Castaño): no se crea lote, solo se suma stock.
    const insertRes = sinVenc ? { meta: { last_row_id: null } } : await run(env,
      `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, precio_recomendado, costo_usado, costo_origen, fecha_revision, revisado_por)
       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
      fechaIngreso, sku, it.nombre, it.categoria, unidad, payload.lote || "", cantidad,
      fechaTxt, calc.estado, calc.prioridad, calc.accion, calc.precioRecomendado || null,
      calc.costoUsado || null, calc.costoOrigen, "", "");
    if (insertRes.meta.last_row_id != null) out.filaIndex = insertRes.meta.last_row_id;

    // 2) Sumar stock en Loyverse (el paso más importante — si falla, se avisa pero no
    //    se corta el resto: el lote de vencimiento ya quedó guardado igual). Único
    //    llamador que pide clampBaseNegativo: recibir mercadería nunca debe sumar sobre
    //    un stock de partida negativo (ver comentario en sumarStockLoyverse).
    try {
      const res = await sumarStockLoyverse(env, it, cantidad, { clampBaseNegativo: true });
      if (res.ok) {
        out.nuevoStock = res.despues;
        const audRes = await run(env,
          `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable, cantidad)
           VALUES (?,?,?,?,?,?,?,?,?,?)`,
          fechaHoraDDMMAAAA(), "recepcion_stock", sku, it.nombre, it.categoria, it.id_loyverse, res.despues,
          (esCambio ? "Cambio con proveedor: +" : esBonif ? "Recepción BONIFICADA (gratis): +" : "Recepción de mercadería: +") + cantidad + " " + unidad + " (" + res.antes + " → " + res.despues + ")" +
          (tieneFecha ? " · vence " + fechaTxt : ""), payload.responsable || "", cantidad);
        if (audRes && audRes.meta) out.auditoriaId = audRes.meta.last_row_id;
        if (esBonif) {
          try {
            await asegurarTablaBonificados(env);
            const costoU = Number(it.costo) || 0;
            await run(env, `INSERT INTO bonificados (fecha, fecha_iso, sku, producto, proveedor, unidades, costo_unit, valor, vencimientos_id, responsable) VALUES (?,?,?,?,?,?,?,?,?,?)`,
              fechaHoraDDMMAAAA(), fechaISO(new Date()), sku, it.nombre,
              String(payload.bonifProveedor || it.proveedor || it.categoria || "").trim() || "Sin proveedor", cantidad, costoU, Math.round(cantidad * costoU), insertRes.meta.last_row_id, payload.responsable || "");
            out.bonificado = true;
          } catch (e) { /* no crítico: el stock ya se sumó */ }
        }
      } else {
        revertirLote = true;
        avisoStockMsg = "⚠️ No se pudo sumar el stock en Loyverse (" + res.motivo + "). Esta recepción NO quedó guardada: vuelve a ingresarla por Recepción.";
      }
    } catch (e) {
      if (/HTTP \d{3}/.test(e.message)) {   // Loyverse respondió con error: el stock seguro no se movió
        revertirLote = true;
        avisoStockMsg = "⚠️ No se pudo sumar el stock en Loyverse (" + e.message + "). Esta recepción NO quedó guardada: vuelve a ingresarla por Recepción.";
      } else {   // sin respuesta (tiempo agotado): no se sabe si el stock llegó a sumarse
        avisoStockMsg = "⚠️ Loyverse no respondió a tiempo: puede que el stock sí se haya sumado. Revisa el stock del producto antes de repetir la recepción.";
      }
    }

    // 2b) Si este producto tenía un pedido confirmado sin recibir ("Ya pedido a
    // X" en Armar pedido), pasa a 'recibido' — no se borra, queda como historial.
    try {
      if (!esCambio) {   // un cambio no es la llegada de un pedido
        // Basta que llegue UN producto de un pedido (mismo proveedor y fecha de llegada) para que todo el pedido
        // pase a 'recibido': así la lista de Recepción no se llena de atrasados. Se lee ANTES de marcar el sku.
        const filaPed = await get(env, "SELECT proveedor, fecha_llegada_estimada FROM pedidos_pendientes WHERE sku = ? AND estado = 'confirmado'", sku);
        await run(env, "UPDATE pedidos_pendientes SET estado = 'recibido' WHERE sku = ? AND estado = 'confirmado'", sku);
        if (filaPed && filaPed.proveedor && filaPed.fecha_llegada_estimada) {
          await run(env, "UPDATE pedidos_pendientes SET estado = 'recibido' WHERE estado = 'confirmado' AND proveedor = ? AND fecha_llegada_estimada = ?", filaPed.proveedor, filaPed.fecha_llegada_estimada);
        }
      }
    } catch (e) {
      // no crítico: si falla, el chip "Ya pedido" simplemente sigue mostrándose.
    }
  })();

  const tareaPrecio = (async () => {
    // 3) Costo y/o precio (opcional): mismo patrón seguro (leer completo → modificar →
    //    reenviar) para no crear un producto nuevo ni perder otros campos de la variante.
    if (precioNuevo == null && costoNuevo == null && !cambioNombreLote) return;
    if (!it.id_loyverse || !it.variant_id) {
      avisoPrecioMsg = "⚠️ No se pudo actualizar costo/precio/nombre: falta id de Loyverse.";
      return;
    }
    try {
      // Deja registro en historial_precios ANTES de escribir en Loyverse (igual que
      // en accionEditarProducto).
      if (precioNuevo != null || costoNuevo != null) {
        await run(env,
          `INSERT INTO historial_precios (sku, fecha, precio_antes, precio_despues, costo_antes, costo_despues, responsable)
           VALUES (?,?,?,?,?,?,?)`,
          sku, fechaHoraDDMMAAAA(), it.precio, precioNuevo != null ? precioNuevo : it.precio,
          it.costo, costoNuevo != null ? costoNuevo : it.costo, payload.responsable || "");
      }
      if (cambioNombreLote) {
        // Nombre (+ costo/precio si vienen) en UN solo envío a Loyverse — el que ya hace accionEditarProducto.
        const cambiosEd = { sku, nombre: nombreNuevoLote, responsable: payload.responsable || "" };
        if (precioNuevo != null) cambiosEd.precio = precioNuevo;
        if (costoNuevo != null) cambiosEd.costo = costoNuevo;
        await accionEditarProducto(env, cambiosEd);
        out.nombreAplicado = nombreNuevoLote;
      } else {
        await actualizarPrecioCostoLoyverse(env, it.id_loyverse, it.variant_id, precioNuevo, costoNuevo);
      }
      const sets = [], vals = [];
      if (precioNuevo != null) { sets.push("precio = ?"); vals.push(precioNuevo); }
      if (costoNuevo != null) { sets.push("costo = ?"); vals.push(costoNuevo); }
      if (sets.length) {
        vals.push(sku);
        await run(env, "UPDATE productos SET " + sets.join(", ") + " WHERE sku = ?", ...vals);
      }
      out.precioAplicado = precioNuevo != null ? precioNuevo : it.precio;
      out.costoAplicado = costoNuevo != null ? costoNuevo : it.costo;
      // Deja rastro en auditoría solo cuando es una edición SIN recepción de stock —
      // el caso con stock ya queda registrado en el "recepcion_stock" de la otra tarea.
      if (cantidad <= 0 && (precioNuevo != null || costoNuevo != null)) {
        const detalle = [];
        if (precioNuevo != null) detalle.push("precio → $" + precioNuevo);
        if (costoNuevo != null) detalle.push("costo → $" + costoNuevo);
        await run(env,
          `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
           VALUES (?,?,?,?,?,?,?,?,?)`,
          fechaHoraDDMMAAAA(), "editar_precio_costo", sku, it.nombre, it.categoria, it.id_loyverse, null,
          "Edición de " + detalle.join(" y "), payload.responsable || "");
      }
    } catch (e) {
      avisoPrecioMsg = "⚠️ Costo/precio no se pudo actualizar en Loyverse (" + e.message + ").";
    }
  })();

  await Promise.allSettled([tareaStock, tareaPrecio]);
  if (revertirLote && out.filaIndex) {
    try {
      await run(env, "DELETE FROM vencimientos WHERE id = ?", out.filaIndex);
      out.loteRevertido = true;
    } catch (e) { /* si no se pudo quitar, el lote queda y se ve en la Ficha */ }
  }
  if (avisoStockMsg || avisoPrecioMsg) out.avisoStock = [avisoStockMsg, avisoPrecioMsg].filter(Boolean).join(" ");

  // 4) Proveedor y/o sector (opcional): son campos solo locales (no existen en Loyverse),
  //    así que se actualizan directo en D1 sin tocar nada más del producto. Si el valor
  //    es nuevo, queda guardado también en el catálogo reutilizable para la próxima vez.
  //    Un valor VACÍO desde Recepción se ignora (no borra): la app llegó a mandar los campos
  //    en blanco por un error de pantalla y eso dejaba productos sin proveedor/sector. Para
  //    quitar un proveedor está la Ficha. El proveedor se guarda con su proveedor_id (antes
  //    solo el texto, y el producto quedaba sin enlazar en Armar pedido).
  const provAplicar = proveedorNuevo ? proveedorNuevo.toUpperCase() : null;
  const sectAplicar = sectorNuevo ? sectorNuevo.toUpperCase() : null;
  if (provAplicar || sectAplicar) {
    const sets = [], vals = [];
    if (provAplicar) {
      await run(env, "INSERT OR IGNORE INTO proveedores (nombre) VALUES (?)", provAplicar);
      const pv = await get(env, "SELECT id FROM proveedores WHERE nombre = ?", provAplicar);
      sets.push("proveedor = ?", "proveedor_id = ?"); vals.push(provAplicar, pv ? pv.id : null);
    }
    if (sectAplicar) {
      await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", sectAplicar);
      sets.push("sector = ?"); vals.push(sectAplicar);
    }
    vals.push(sku);
    await run(env, "UPDATE productos SET " + sets.join(", ") + " WHERE sku = ?", ...vals);
  }
  out.proveedorAplicado = provAplicar || it.proveedor;
  out.sectorAplicado = sectAplicar || it.sector;

  return out;
}

// ============================================================
//  RECUENTO RÁPIDO DE STOCK — el usuario escribe la cantidad que contó
//  físicamente, sin pedir motivo ni responsable (portado de Marín 376,
//  marin376-cloudflare/src/index.js:2442-2495). Usado por 5 pantallas
//  distintas (Reconteo de stock, Ficha "Recontar", Recepción "Ajustar
//  stock", Vencimientos "Editar fecha"/stock, Riesgo de quiebre) — todas
//  mandan {sku, stockNuevo, responsable} y esperan {stockNuevo,
//  trackHabilitado, avisoStock} de vuelta.
//  ANTES había acá una función distinta (con el mismo nombre) que exigía
//  motivo+responsable+modo — nadie en el frontend la llamaba así; quedó
//  huérfana desde que se portó Fase 2 y nunca se reemplazó, así que las 5
//  pantallas de arriba fallaban siempre con "Indica el motivo del ajuste".
// ============================================================
// Conteo en bodega (Reconteo con Bodega/Sala). Con stockTotal fija el stock (bodega + sala); siempre deja registro en auditoría
// (acción "reconteo_bodega") para que todos los celulares vean lo contado en bodega y lo sumen al contar la sala.
async function accionReconteoBodega(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const n = Number(payload.cantidad);
  if (payload.cantidad == null || payload.cantidad === "" || isNaN(n) || n < 0) throw new Error("Cantidad de bodega inválida");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + sku);
  // stockTotal (opcional): la app manda bodega + sala ya contada hoy; se fija ese stock en Loyverse.
  let total = null, aj = null;
  if (payload.stockTotal != null && payload.stockTotal !== "") {
    total = Number(payload.stockTotal);
    if (isNaN(total) || total < 0) throw new Error("Stock total inválido");
    aj = await accionAjustarStock(env, { sku, stockNuevo: total, responsable: payload.responsable, _sinAuditoria: true });
  }
  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "reconteo_bodega", sku, it.nombre, it.categoria, it.id_loyverse, n,
    total == null ? "Conteo en bodega (no cambia el stock): " + n
      : "Conteo en bodega: " + n + " · stock " + (aj && aj.stockAntes != null ? aj.stockAntes : "s/d") + " → " + total + " (bodega + sala)",
    String(payload.responsable || "").trim());
  return { sku, nombre: it.nombre, cantidad: n, stockNuevo: total, stockAntes: aj ? aj.stockAntes : undefined,
    trackHabilitado: aj ? aj.trackHabilitado : undefined, avisoStock: aj ? aj.avisoStock : undefined };
}

async function accionAjustarStock(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU del producto");
  const nuevo = Number(payload.stockNuevo);
  if (payload.stockNuevo == null || payload.stockNuevo === "" || isNaN(nuevo) || nuevo < 0) {
    throw new Error("Indica la cantidad contada (0 o mayor)");
  }

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado en el catálogo local: " + sku);

  const stockAntes = it.stock;
  let trackHabilitadoAhora = false;

  if (!it.track_stock) {
    if (!it.id_loyverse) throw new Error("Falta el id de Loyverse (vuelve a sincronizar el catálogo)");
    try {
      await accionHabilitarTrackStock(env, { sku });
      it.track_stock = 1;
      trackHabilitadoAhora = true;
      await logMsg(env, "🔓 'Seguir inventario' habilitado en Loyverse: " + it.nombre + " (" + sku + ")");
    } catch (e) {
      // No se pudo habilitar en Loyverse (API lo rechazó o falló la conexión) — igual se
      // guarda el conteo como referencia local, para no dejar al usuario sin poder
      // registrar su trabajo solo porque Loyverse no respondió en ese momento.
      await run(env, "UPDATE productos SET stock = ? WHERE sku = ?", nuevo, sku);
      if (!payload._sinAuditoria) await run(env,
        `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
         VALUES (?,?,?,?,?,?,?,?,?)`,
        fechaHoraDDMMAAAA(), "recuento_stock", sku, it.nombre, it.categoria, it.id_loyverse, nuevo,
        "Recuento físico (solo local — no se pudo habilitar seguimiento en Loyverse: " + e.message + "): " +
        (stockAntes == null ? "s/d" : stockAntes) + " → " + nuevo, String(payload.responsable || "").trim());
      return {
        sku, nombre: it.nombre, sinControlStock: true, stockAntes, stockNuevo: nuevo,
        avisoStock: "⚠️ No se pudo activar 'Seguir inventario' en Loyverse automáticamente (" + e.message + "). El conteo quedó guardado solo en el sistema local — actívalo a mano en Loyverse si quieres que quede sincronizado."
      };
    }
  }

  if (!it.variant_id) throw new Error("Falta variant_id (vuelve a sincronizar el catálogo)");
  const { storeId } = await obtenerStoreId(env);
  await loyversePost(env, "/inventory", { inventory_levels: [{ variant_id: it.variant_id, store_id: storeId, stock_after: nuevo }] });
  await run(env, "UPDATE productos SET stock = ? WHERE sku = ?", nuevo, sku);
  if (!payload._sinAuditoria) await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "recuento_stock", sku, it.nombre, it.categoria, it.id_loyverse, nuevo,
    (trackHabilitadoAhora ? "Se habilitó 'Seguir inventario' y se registró el primer conteo: " : "Recuento físico: ") +
    (stockAntes == null ? "s/d" : stockAntes) + " → " + nuevo, String(payload.responsable || "").trim());
  await logMsg(env, "🔢 Recuento: " + it.nombre + " (" + sku + ") · " + stockAntes + " → " + nuevo);

  return { sku, nombre: it.nombre, stockAntes, stockNuevo: nuevo, trackHabilitado: trackHabilitadoAhora };
}

// ============================================================
//  HISTORIAL DE UN PRODUCTO — últimos movimientos de auditoría
//  (recepciones, ajustes, ediciones de precio/costo) para mostrar
//  en "Recibir productos" y permitir revisar qué pasó y quién lo hizo.
// ============================================================
async function historialProducto(env, sku, limit) {
  const { results } = await env.DB.prepare(
    "SELECT fecha, accion, stock, motivo, responsable FROM auditoria WHERE sku = ? ORDER BY id DESC LIMIT ?"
  ).bind(sku, limit || 30).all();
  return results;
}

// ============================================================
//  MOTOR DE PRIORIDAD DE VENCIMIENTOS (portado de Marín 376, Fase 1) —
//  calcula estado/prioridad/acción/precio recomendado de UN lote según la
//  vida útil configurada para su categoría (config_vida_util) y los días
//  que faltan para vencer. Reemplaza, para lotes CON fecha, el "Pendiente"
//  fijo que Argomedo usaba antes — un lote sin fecha sigue quedando "Sin
//  fecha" igual que antes, sin pasar por este cálculo. Los estados
//  manuales propios de Argomedo (Retirado/Cambiado/Descuento recibido/
//  Desechado/Revisado, ver ESTADOS_VENCIMIENTO) no los toca este motor —
//  solo calcula la parte "activa, todavía sin revisar" del lote.
// ============================================================
const VIDA_UTIL_DEFAULT = { dias: 15, tipo: "larga" };

function redondeoPsicologico(p) {
  const base = Math.floor(p / 100) * 100;
  const candidatos = [base + 90, base + 50, base + 190, base + 150];
  let best = candidatos[0], bd = Math.abs(candidatos[0] - p);
  candidatos.forEach(c => { const d = Math.abs(c - p); if (d < bd) { bd = d; best = c; } });
  return best;
}

async function getVidaUtilTabla(env) {
  const { results } = await env.DB.prepare("SELECT * FROM config_vida_util").all();
  const out = {};
  results.forEach(r => { out[r.categoria] = { dias: r.dias_alerta, tipo: r.tipo, nota: r.nota }; });
  return out;
}
function vidaUtilCat(cat, tabla) {
  return tabla[cat] || VIDA_UTIL_DEFAULT;
}

// Margen promedio real de la categoría (mín. 3 productos comparables) — solo se usa
// para ESTIMAR el costo de un lote cuyo producto no tiene costo cargado en Loyverse.
async function margenPromedioCategoria(env, cat) {
  const { results } = await env.DB.prepare(
    "SELECT costo, precio FROM productos WHERE categoria = ? AND costo > 0 AND precio > 0 AND precio > costo"
  ).bind(cat).all();
  if (results.length < 3) return null;
  const ms = results.map(r => (r.precio - r.costo) / r.precio);
  return ms.reduce((a, b) => a + b, 0) / ms.length;
}

// `lote` necesita {categoria, fechaVencimiento} (DD/MM/AAAA); `productoRow` es una fila
// de `productos` (o null); `ventaRow` trae {u30} (o null); `saltarMargen=true` evita la
// consulta de margen promedio (se usa en el recálculo masivo, para no hacer N consultas).
async function calcularLote(env, lote, productoRow, ventaRow, tablaVidaUtil, saltarMargen) {
  const hoy = new Date(); hoy.setHours(0, 0, 0, 0);
  const venc = parseFechaDDMMAAAA(lote.fechaVencimiento);
  if (!venc) return { estado: "Vigente", prioridad: "—", accion: "⚠️ Fecha inválida", precioRecomendado: null, costoUsado: 0, costoOrigen: "" };

  const diasRestantes = Math.round((venc - hoy) / 86400000);
  const cfgCat = vidaUtilCat(lote.categoria, tablaVidaUtil);

  const it = productoRow || {};
  const precioActual = it.precio || 0;
  let costoUsado = it.costo || 0, costoOrigen = "real";
  if (!costoUsado) {
    const m = saltarMargen ? null : await margenPromedioCategoria(env, lote.categoria);
    if (m != null) { costoUsado = Math.round(precioActual * (1 - m)); costoOrigen = "estimado"; }
    else costoOrigen = "sin_datos";
  }

  const v = ventaRow || {};
  const ventaDiaria = (v.u30 || 0) / 30;
  const cobertura = ventaDiaria > 0 ? (it.stock || 0) / ventaDiaria : Infinity;
  const acelerar = diasRestantes >= 0 && diasRestantes <= 7 && cobertura > diasRestantes * 1.3;

  let estado, prioridad, accion, descuento = 0;
  if (diasRestantes <= 0) {
    if (cfgCat.tipo === "cambio") { estado = "Vencido"; prioridad = "⚫"; accion = "Vencido — gestionar cambio con proveedor"; descuento = 0; }
    else { estado = "Vencido"; prioridad = "⚫"; accion = "Vencido — retirar y registrar merma"; descuento = 1; }
  } else if (diasRestantes > cfgCat.dias) {
    estado = "Vigente"; prioridad = "—"; accion = "—"; descuento = 0;
  } else if (cfgCat.tipo === "cambio") {
    estado = "Por vencer";
    const diasEnVentana = cfgCat.dias - diasRestantes;
    if (diasEnVentana <= 5) { prioridad = "🟢"; accion = "Gestionar cambio con proveedor"; }
    else if (diasEnVentana <= 15) { prioridad = "🟡"; accion = "Gestionar cambio con proveedor (urgente)"; }
    else { prioridad = "🔴"; accion = "Gestionar cambio con proveedor (muy atrasado)"; }
    descuento = 0;
  } else {
    estado = "Por vencer";
    if (cfgCat.tipo === "corta") {
      if (diasRestantes >= 5) { prioridad = "🟡"; accion = "Reubicar, sin rebaja"; descuento = 0; }
      else if (diasRestantes >= 3) { prioridad = "🟠"; accion = "Rebaja 25%"; descuento = 0.25; }
      else if (diasRestantes >= 1) { prioridad = "🔴"; accion = "Rebaja 45%"; descuento = 0.45; }
      else { prioridad = "⚫"; accion = "Liquidar al costo"; descuento = 1; }
      if (acelerar && descuento < 0.45 && diasRestantes >= 1) {
        prioridad = "🔴"; accion = "Rebaja 45% (acelerado: el stock no alcanza a rotar)"; descuento = 0.45;
      }
    } else {
      const diasEnVentana = cfgCat.dias - diasRestantes;
      if (diasEnVentana <= 1) { prioridad = "🟢"; accion = "Gestionar cambio con proveedor"; descuento = 0; }
      else if (diasEnVentana <= 6) { prioridad = "🟡"; accion = "Rebaja 10%"; descuento = 0.10; }
      else if (diasEnVentana <= 11) { prioridad = "🟠"; accion = "Rebaja 20%"; descuento = 0.20; }
      else { prioridad = "🔴"; accion = "Liquidación 50%"; descuento = 0.50; }
      if (acelerar && descuento < 0.50) {
        prioridad = "🔴"; accion = "Liquidación 50% (acelerado: el stock no alcanza a rotar)"; descuento = 0.50;
      }
    }
  }

  let precioRecomendado = null;
  if (precioActual > 0 && cfgCat.tipo !== "cambio") {
    if (descuento === 0) precioRecomendado = (estado === "Vigente") ? null : precioActual;
    else if (descuento === 1) precioRecomendado = costoUsado || null;
    else precioRecomendado = redondeoPsicologico(Math.max(Math.round(precioActual * (1 - descuento)), costoUsado || 0));
  }

  return { estado, prioridad, accion, precioRecomendado, costoUsado, costoOrigen, diasRestantes };
}

// ---- Lotes "más antiguo primero" (FIFO) ----
// Lo vendido sale primero del lote más antiguo. Con el stock real del producto se reparte desde el lote más NUEVO hacia
// atrás: cada lote conserva como máximo lo que queda; un lote al que ya no le queda nada se vendió completo y se cierra
// ('Revisado', motivo 'vendido'), y uno al que le queda una parte pasa a mostrar solo esas unidades. Así un lote vencido
// desaparece cuando llegó uno nuevo y el stock ya no alcanza para unidades viejas, y los avisos muestran cantidades reales.
// Entran todos los lotes abiertos (también los "Sin fecha", que son recepciones reales). No entran: los cerrados, los
// "Retirado" (ya salieron del stock) ni los que tienen un descuento activo (siguen su propio flujo). Solo productos con
// control de stock y stock > 0 (sin stock los cierra autoResolverSiSinStock).
async function aplicarFifoLotes(env, skus) {
  const filtro = Array.isArray(skus) && skus.length ? [...new Set(skus.map(String))] : null;
  const base = "SELECT id, sku, cantidad FROM vencimientos WHERE estado NOT IN ('Revisado','Retirado','Cambiado','Descuento recibido','Desechado') " +
    "AND COALESCE(descuento_activo, 0) = 0 AND sku IS NOT NULL";
  let lotes = [];
  if (filtro) {
    for (let i = 0; i < filtro.length; i += 90) {
      const parte = filtro.slice(i, i + 90);
      const { results } = await env.DB.prepare(base + " AND sku IN (" + parte.map(() => "?").join(",") + ")").bind(...parte).all();
      lotes.push(...(results || []));
    }
  } else {
    const { results } = await env.DB.prepare(base).all();
    lotes = results || [];
  }
  if (!lotes.length) return { cerrados: 0, ajustados: 0 };
  const porSku = {};
  lotes.forEach(l => { (porSku[l.sku] = porSku[l.sku] || []).push(l); });
  const skusL = Object.keys(porSku);
  const prod = {};
  for (let i = 0; i < skusL.length; i += 90) {
    const parte = skusL.slice(i, i + 90);
    const { results } = await env.DB.prepare("SELECT sku, stock, track_stock FROM productos WHERE sku IN (" + parte.map(() => "?").join(",") + ")").bind(...parte).all();
    (results || []).forEach(p => { prod[p.sku] = p; });
  }
  const ahora = fechaHoraDDMMAAAA();
  const stmts = [];
  let cerrados = 0, ajustados = 0;
  for (const sku of skusL) {
    const p = prod[sku];
    if (!p || !Number(p.track_stock) || p.stock == null) continue;
    let resto = Number(p.stock);
    if (!(resto > 0)) continue;
    const ls = porSku[sku].slice().sort((a, b) => Number(b.id) - Number(a.id));   // más nuevo primero
    for (const l of ls) {
      const cant = Number(l.cantidad) || 0;
      if (cant <= 0) continue;
      const queda = Math.max(0, Math.min(cant, resto));
      resto = Math.round((resto - queda) * 1000) / 1000;
      if (queda <= 0) {
        stmts.push(env.DB.prepare("UPDATE vencimientos SET estado='Revisado', motivo_cierre='vendido', accion=?, fecha_revision=?, revisado_por='sistema' WHERE id=?")
          .bind("Vendido — este lote ya se vendió (sale primero el más antiguo)", ahora, l.id));
        cerrados++;
      } else if (queda < cant) {
        stmts.push(env.DB.prepare("UPDATE vencimientos SET cantidad=? WHERE id=?").bind(queda, l.id));
        ajustados++;
      }
    }
  }
  if (stmts.length) await batchRun(env, stmts, 100);
  return { cerrados, ajustados };
}

// Recalcula estado/prioridad/acción/precio de TODOS los lotes activos (con fecha,
// sin revisar todavía y sin un descuento ya activo) — se invoca a pedido
// (?action=recalcular_vencimientos) y conviene sumarla al cron diario que ya existe.
async function recalcularVencimientosD1(env) {
  try { await aplicarFifoLotes(env); } catch (e) { await logMsg(env, "⚠️ FIFO de lotes falló: " + e.message); }
  const { results: rows } = await env.DB.prepare(
    "SELECT * FROM vencimientos WHERE estado NOT IN ('Revisado','Retirado','Cambiado','Descuento recibido','Desechado') " +
    "AND fecha_vencimiento IS NOT NULL AND fecha_vencimiento != '' AND sku IS NOT NULL " +
    "AND (descuento_activo IS NULL OR descuento_activo = 0)"
  ).all();
  if (!rows.length) return 0;
  const [{ results: prodRows }, ventaRows, tablaVidaUtil] = await Promise.all([
    env.DB.prepare("SELECT * FROM productos").all(),
    ventasResumenTodas(env),
    getVidaUtilTabla(env)
  ]);
  const prodMap = {}; prodRows.forEach(p => { prodMap[p.sku] = p; });
  const ventaMap = {}; ventaRows.forEach(v => { ventaMap[v.sku] = v; });

  const stmts = [];
  for (const row of rows) {
    // Producto sin stock: el lote se cierra solo y no se vuelve a calcular encima de ese cierre.
    if (await autoResolverSiSinStock(env, row.id, prodMap[row.sku], row.estado)) continue;
    const calc = await calcularLote(env, { categoria: row.categoria, fechaVencimiento: row.fecha_vencimiento },
      prodMap[row.sku], ventaMap[row.sku], tablaVidaUtil, true);
    stmts.push(env.DB.prepare(
      "UPDATE vencimientos SET estado=?, prioridad=?, accion=?, precio_recomendado=?, costo_usado=?, costo_origen=? WHERE id=?"
    ).bind(calc.estado, calc.prioridad, calc.accion, calc.precioRecomendado || null, calc.costoUsado || null, calc.costoOrigen, row.id));
  }
  await batchRun(env, stmts, 100);
  return stmts.length;
}

// ============================================================
//  VENCIMIENTOS (Módulo 5) — lista de lotes con fecha de
//  vencimiento y cambio de estado (Cambiado / Descuento recibido /
//  Desechado), con retiro opcional de stock en Loyverse.
// ============================================================

// Días restantes hasta la fecha de vencimiento (negativo = ya vencido).
// Devuelve null si el lote no tiene fecha cargada.
function diasRestantes(fechaTxt) {
  const d = parseFechaDDMMAAAA(fechaTxt);
  if (!d) return null;
  const hoy = parseFechaDDMMAAAA(fechaDDMMAAAA());
  return Math.round((d - hoy) / 86400000);
}

// Clasifica la urgencia para pintar la fila en la app:
//  vencido (<0d) / urgente (0-3d) / proximo (4-7d) / ok (>7d) / sin_fecha
function urgenciaDe(dias) {
  if (dias == null) return "sin_fecha";
  if (dias < 0) return "vencido";
  if (dias <= 3) return "urgente";
  if (dias <= 7) return "proximo";
  return "ok";
}

// GET /?action=vencimientos[&estado=Pendiente][&sku=XXXX]
// Por defecto trae los lotes "activos" (Pendiente / Revisado / Sin fecha),
// ordenados por fecha de vencimiento más próxima primero. Si se pasa
// estado=todos, trae también los ya cerrados (Cambiado/Descuento recibido/Desechado).
// Si el producto de un lote ya no tiene stock (se vendió todo), no queda nada físico que retirar/gestionar para NINGÚN lote
// activo de ese SKU — vencido o no. Se cierra solo como "Revisado" con motivo 'sin_stock' (igual que en Marín). Solo si el
// producto lleva control de stock (track_stock): sin eso un 0 no es una señal confiable. Un lote "Retirado" nunca se pisa:
// retirarlo deja el stock en 0 y sigue en Pendientes hasta confirmar el cambio o la merma.
async function autoResolverSiSinStock(env, filaId, productoRow, estadoActual) {
  if (estadoActual === "Retirado") return false;
  const sinStock = productoRow && productoRow.track_stock && productoRow.stock != null && Number(productoRow.stock) <= 0;
  if (!sinStock) return false;
  await run(env,
    "UPDATE vencimientos SET estado='Revisado', motivo_cierre='sin_stock', accion=?, fecha_revision=?, revisado_por='sistema' WHERE id=?",
    "Sin stock — ya no hay nada que retirar", fechaHoraDDMMAAAA(), filaId);
  return true;
}

async function listaVencimientos(env, { estado, sku } = {}) {
  // Lista activa: antes de leer, se ajustan los lotes con la regla "más antiguo primero" (cierra lo ya vendido).
  if (!estado) { try { await aplicarFifoLotes(env, sku ? [sku] : null); } catch (e) { await logMsg(env, "⚠️ FIFO de lotes falló: " + e.message); } }
  let sql = "SELECT * FROM vencimientos WHERE 1=1";
  const params = [];
  if (sku) { sql += " AND sku = ?"; params.push(sku); }
  if (estado && estado !== "todos") { sql += " AND estado = ?"; params.push(estado); }
  else if (!estado) {
    sql += " AND estado NOT IN ('Cambiado','Descuento recibido','Desechado','Revisado')";
    // Los lotes "Sin fecha" no tienen nada que avisar: no se envían a la lista (siguen guardados como historial de recepción).
    sql += " AND (COALESCE(fecha_vencimiento, '') <> '' OR estado = 'Retirado')";
  }
  sql += " ORDER BY (fecha_vencimiento = '') ASC, id DESC";
  let { results } = await env.DB.prepare(sql).bind(...params).all();
  if (!estado) {
    // Lista activa por defecto: los lotes de productos sin stock se cierran solos y no se muestran (ver autoResolverSiSinStock).
    // Los que ya tienen un descuento activo siguen su propio flujo de gestión y no se tocan.
    const skus = [...new Set(results.filter(r => r.sku && !r.descuento_activo && r.estado !== "Retirado").map(r => r.sku))];
    const prodMap = {};
    for (let i = 0; i < skus.length; i += 90) {
      const lote = skus.slice(i, i + 90);
      const { results: pr } = await env.DB.prepare(
        `SELECT sku, stock, track_stock FROM productos WHERE sku IN (${lote.map(() => "?").join(",")})`).bind(...lote).all();
      pr.forEach(p => { prodMap[p.sku] = p; });
    }
    const activos = [];
    for (const r of results) {
      if (r.sku && !r.descuento_activo && await autoResolverSiSinStock(env, r.id, prodMap[r.sku], r.estado)) continue;
      activos.push(r);
    }
    results = activos;
  }
  return results.map(r => {
    const dias = diasRestantes(r.fecha_vencimiento);
    return { ...r, diasRestantes: dias, urgencia: urgenciaDe(dias) };
  }).sort((a, b) => {
    // Vencidos y urgentes primero; sin fecha al final.
    const rank = v => v.diasRestantes == null ? 999999 : v.diasRestantes;
    return rank(a) - rank(b);
  });
}

// Arma y manda la notificación push con el resumen de productos por vencer — se
// llama desde scheduled() a las 8:00 y 15:00 hora Chile. Si no hay nada urgente
// (vencido o vence en 3 días o menos), no manda notificación — silencio significa
// que todo está bien, evita interrumpir sin motivo.
async function chequearYNotificarVencimientos(env) {
  const lista = await listaVencimientos(env, {});
  const urgentes = lista.filter(l => l.urgencia === "vencido" || l.urgencia === "urgente");
  if (!urgentes.length) { await logMsg(env, "✓ Vencimientos: nada urgente, no se envía notificación"); return; }

  const vencidos = urgentes.filter(l => l.urgencia === "vencido").length;
  const titulo = "⏰ " + urgentes.length + " producto" + (urgentes.length === 1 ? "" : "s") + " por vencer";
  const primeros = urgentes.slice(0, 3).map(l => l.producto).join(", ");
  const cuerpo = primeros + (urgentes.length > 3 ? " y " + (urgentes.length - 3) + " más" : "") +
    (vencidos ? " · " + vencidos + " ya vencido" + (vencidos === 1 ? "" : "s") : "");

  const resultado = await webPushEnviarATodos(env, titulo, cuerpo, "./");
  await logMsg(env, "🔔 Vencimientos: " + urgentes.length + " productos · push enviados a " +
    resultado.enviados + "/" + resultado.total + " celulares" + (resultado.expiradas ? " (" + resultado.expiradas + " expiradas, eliminadas)" : ""));
}


// POST { action:'vencimiento_estado', payload:{ id, estado, responsable,
//        retirarStock (bool), cantidadRetiro } }
//  → cambia el estado del lote (Revisado, Cambiado, Descuento recibido,
//    Desechado) y, si retirarStock es true, resta esa cantidad del stock
//    en Loyverse (retiro de góndola) dejando registro en auditoría.
const ESTADOS_VENCIMIENTO = ["Pendiente", "Retirado", "Revisado", "Cambiado", "Descuento recibido", "Desechado", "Sin fecha"];
async function accionVencimientoEstado(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del lote");

  const estado = String(payload.estado || "").trim();
  if (!ESTADOS_VENCIMIENTO.includes(estado)) throw new Error("Estado inválido: " + estado);

  const responsable = String(payload.responsable || "").trim();
  if (!responsable) throw new Error("Indica el usuario responsable");

  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");

  const fecha = fechaHoraDDMMAAAA();
  const out = { id, estado, retiroStock: null };

  // Retiro de góndola: resta stock en Loyverse solo para estados de cierre
  // (el producto sale de la venta) y solo si el usuario lo pidió explícitamente.
  const estadosQueRetiran = ["Cambiado", "Descuento recibido", "Desechado"];
  if (payload.retirarStock && estadosQueRetiran.includes(estado)) {
    const cantidadRetiro = Number(payload.cantidadRetiro) || Number(lote.cantidad) || 0;
    if (cantidadRetiro > 0) {
      const it = await get(env, "SELECT * FROM productos WHERE sku = ?", lote.sku);
      if (!it) throw new Error("Producto no encontrado en el catálogo local: " + lote.sku);
      const res = await sumarStockLoyverse(env, it, -cantidadRetiro);
      if (res.ok) {
        out.retiroStock = { antes: res.antes, despues: res.despues, cantidad: cantidadRetiro };
        await run(env,
          `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
           VALUES (?,?,?,?,?,?,?,?,?)`,
          fecha, "retiro_gondola", lote.sku, lote.producto, lote.categoria, it.id_loyverse, res.despues,
          "Retiro de góndola (" + estado + "): -" + cantidadRetiro + " " + lote.unidad + " (" + res.antes + " → " + res.despues + ") · lote vence " + lote.fecha_vencimiento,
          responsable);
      } else {
        out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
      }
    }
  }

  await run(env,
    `UPDATE vencimientos SET estado = ?, fecha_revision = ?, revisado_por = ?${estado === "Retirado" ? ", fecha_retiro = ?" : ""} WHERE id = ?`,
    ...(estado === "Retirado" ? [estado, fecha, responsable, fecha, id] : [estado, fecha, responsable, id]));

  return out;
}

// POST { action:'vencimiento_eliminar', payload:{id,responsable} } → elimina un lote
// de vencimientos (ej. se cargó por error). No toca stock ni Loyverse — si el lote ya
// sumó stock al recibirse, esa parte se corrige por separado con un ajuste de stock.
async function accionEliminarLoteVencimiento(env, payload) {
  payload = payload || {};
  // Los Cumpas llama a este id "id"; Marín Pedidos (Fase 2) lo llama "filaIndex" —
  // mismo campo (vencimientos.id), se aceptan los dos nombres.
  const id = Number(payload.id || payload.filaIndex);
  if (!id) throw new Error("Falta el id del lote");
  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");
  await run(env, "DELETE FROM vencimientos WHERE id = ?", id);
  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "vencimiento_eliminado", lote.sku, lote.producto, lote.categoria, null, null,
    "Lote eliminado de Vencimientos (" + lote.cantidad + " " + lote.unidad + ", vencía " + (lote.fecha_vencimiento || "sin fecha") + ")",
    payload.responsable || "");

  const out = { id };
  // Marín Pedidos (Ficha de producto → eliminar lote) opcionalmente manda `cantidad`
  // para revertir la recepción en Loyverse a la vez que se borra el lote — sin esto,
  // el stock quedaría "adelantado" respecto al lote que ya no existe.
  const cantidadRevertir = Number(payload.cantidad) || 0;
  if (cantidadRevertir > 0) {
    const it = await get(env, "SELECT * FROM productos WHERE sku = ?", payload.sku || lote.sku);
    if (it) {
      try {
        const res = await sumarStockLoyverse(env, it, -cantidadRevertir);
        if (res && res.ok) out.nuevoStock = res.despues;
        else if (res) out.avisoStock = "⚠️ No se pudo revertir el stock en Loyverse (" + (res.motivo || "") + "). Revísalo a mano.";
      } catch (e) {
        out.avisoStock = "⚠️ No se pudo revertir el stock en Loyverse. Revísalo a mano.";
      }
    }
  }
  return out;
}

// POST { action:'vencimiento_fecha', payload:{id,fechaVencimiento,responsable} } → corrige
// la fecha de vencimiento de un lote ya creado. No toca stock ni estado, salvo que el
// lote estuviera "Sin fecha": ahí pasa a "Pendiente" porque ya tiene una fecha real.
async function accionEditarFechaVencimiento(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del lote");
  const fechaTxt = String(payload.fechaVencimiento || "").trim();
  if (!fechaTxt || !parseFechaDDMMAAAA(fechaTxt)) throw new Error("Fecha inválida (usa DD/MM/AAAA)");
  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");

  // Recalcula estado/prioridad/acción/precio recomendado con la fecha nueva (motor de
  // Marín 376, ver calcularLote) — antes esto solo pisaba "Sin fecha" por "Pendiente".
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", lote.sku);
  const tablaVidaUtil = await getVidaUtilTabla(env);
  const calc = await calcularLote(env, { categoria: lote.categoria, fechaVencimiento: fechaTxt }, it, null, tablaVidaUtil);

  await run(env,
    "UPDATE vencimientos SET fecha_vencimiento = ?, estado = ?, prioridad = ?, accion = ?, precio_recomendado = ? WHERE id = ?",
    fechaTxt, calc.estado, calc.prioridad, calc.accion, calc.precioRecomendado || null, id);
  return { id, fechaVencimiento: fechaTxt, estado: calc.estado, prioridad: calc.prioridad, accion: calc.accion };
}

// POST { action:'revisar_lote', payload:{filaIndex,revisadoPor,resultado,cantidad?} } —
// portado de Marín 376 (Fase 2), adaptado a los nombres de columna de Los Cumpas.
// `resultado`:
//  - 'retirado' → se sacó físicamente de la góndola, pendiente de que el proveedor lo
//    cambie o quede como merma (estado='Retirado', fecha_retiro). Admite retiro
//    PARCIAL (`cantidad` menor al total del lote): la fila original se cierra
//    reflejando solo lo retirado, y el remanente vuelve a Lista con su estado
//    original (Vencido/Por vencer) en una fila nueva — no se retiró de verdad, así
//    que no debe desaparecer de la lista. Descuenta stock real en Loyverse (fresco,
//    no cacheado) porque es una salida real, no solo un cambio de estado.
//  - 'vendido' / 'merma' / 'revisado' → cierre directo sin pasar por "Retirado" (se
//    liquidó tal cual, se comprobó que está bien, etc.) — no toca stock (ya se
//    vendió normal por caja, o directamente no salió nada).
// ============================================================
//  REVISIÓN DE VENCIDOS (escaneo) — portado de Marín 376
// ============================================================
// Escaneas lo retirado; el reparto sale del lote vencido más viejo al más nuevo: proveedores "de cambio" → Pendientes,
// el resto → merma, y lo que sobra del lote se da por vendido. Se guarda el reparto en el lote (trazabilidad).
let _repartoColOk = false;
async function asegurarColumnaReparto(env) {
  if (_repartoColOk) return;
  try { await run(env, "ALTER TABLE vencimientos ADD COLUMN reparto_json TEXT"); } catch (e) { /* ya existía */ }
  try { await run(env, "ALTER TABLE vencimientos ADD COLUMN motivo_cierre TEXT"); } catch (e) { /* ya existía */ }
  try { await run(env, "ALTER TABLE vencimientos ADD COLUMN fecha_revision TEXT"); } catch (e) { /* ya existía */ }
  try { await run(env, "ALTER TABLE vencimientos ADD COLUMN revisado_por TEXT"); } catch (e) { /* ya existía */ }
  _repartoColOk = true;
}
async function _qAllRv(env, sql, ...params) {
  const st = params.length ? env.DB.prepare(sql).bind(...params) : env.DB.prepare(sql);
  return (await st.all()).results || [];
}
const ESTADOS_CERRADOS_VENC = ["Revisado", "Retirado", "Cambiado", "Descuento recibido", "Desechado"];
function _diasHastaVencRv(fechaTxt) {
  const venc = parseFechaDDMMAAAA(fechaTxt);
  if (!venc) return null;
  const [y, m, d] = fechaISO().split("-").map(Number);
  return Math.round((venc - new Date(y, m - 1, d)) / 86400000);
}
// San Jorge hace la nota de crédito de lo que sobra al vencer, con la condición de AVISARLE ANTES de que venza
// (igual que en Marín 376). "Informado" deja la fecha en el lote; no mueve stock ni lo saca de la venta.
async function accionMarcarInformado(env, payload) {
  payload = payload || {};
  const ids = (Array.isArray(payload.filaIndexes) ? payload.filaIndexes : []).map(Number).filter(n => n > 0);
  if (!ids.length) throw new Error("No hay lotes para marcar como informados");
  const hoy = fechaISO();
  let n = 0;
  for (const id of ids) {
    const r = await run(env,
      "UPDATE vencimientos SET informado_vendedor = ?, informado_por = ? WHERE id = ? AND informado_vendedor IS NULL AND COALESCE(estado,'') NOT IN ('Revisado','Retirado')",
      hoy, payload.informadoPor || "", id);
    n += (r.meta && r.meta.changes) || 0;
  }
  await logMsg(env, "📨 San Jorge: " + n + " lote(s) informados al vendedor");
  return { ok: true, informados: n, fecha: hoy };
}
async function destinoVencidoRv(env, categoria, tabla, lote) {
  // San Jorge: va a Pendientes (nota de crédito) solo si se informó al vendedor antes de vencer; si no, merma.
  if (String(categoria || "").trim().toUpperCase() === "SAN JORGE") {
    const inf = lote && lote.informado_vendedor;
    const venc = lote && parseFechaDDMMAAAA(lote.fecha_vencimiento);
    if (inf && venc) {
      const [y, m, d] = String(inf).split("-").map(Number);
      if (new Date(y, m - 1, d) <= venc) return { destino: "pendientes", regla: "San Jorge: informado antes de vencer (nota de crédito)" };
    }
    return { destino: "merma", regla: "San Jorge: no se informó antes de vencer" };
  }
  const tipo = vidaUtilCat(categoria, tabla).tipo;
  return tipo === "cambio"
    ? { destino: "pendientes", regla: "Proveedor con cambio: Pendientes" }
    : { destino: "merma", regla: "Proveedor sin cambio: merma" };
}
async function planRevisionVencidos(env, items) {
  await asegurarColumnaReparto(env);
  const tabla = await getVidaUtilTabla(env);
  const porSku = {};
  (items || []).forEach(i => { const sk = String(i.sku || ""); const c = Number(i.cantidad) || 0; if (sk && c > 0) porSku[sk] = (porSku[sk] || 0) + c; });
  const todos = await _qAllRv(env,
    "SELECT * FROM vencimientos WHERE sku IS NOT NULL AND COALESCE(estado,'') NOT IN ('" + ESTADOS_CERRADOS_VENC.join("','") + "') AND cantidad > 0");
  const vencidos = todos.filter(r => { const d = _diasHastaVencRv(r.fecha_vencimiento); return d != null && d <= 0; });
  const lotesPorSku = {};
  vencidos.forEach(r => { (lotesPorSku[r.sku] = lotesPorSku[r.sku] || []).push(r); });
  Object.values(lotesPorSku).forEach(a => a.sort((x, y) => (parseFechaDDMMAAAA(x.fecha_vencimiento) - parseFechaDDMMAAAA(y.fecha_vencimiento)) || (x.id - y.id)));
  const lineas = [], sinLote = [], tomados = new Set();
  for (const sku of Object.keys(porSku)) {
    let resto = porSku[sku];
    const prod = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
    for (const l of (lotesPorSku[sku] || [])) {
      if (resto <= 0) break;
      const tomar = Math.min(resto, Number(l.cantidad));
      resto -= tomar; tomados.add(l.id);
      const dest = await destinoVencidoRv(env, l.categoria, tabla, l);
      lineas.push({ filaIndex: l.id, sku, producto: l.producto, categoria: l.categoria, lote: l.lote || "", fechaVencimiento: l.fecha_vencimiento,
        cantidadLote: Number(l.cantidad), retiradas: tomar, vendidas: Number(l.cantidad) - tomar, unidad: l.unidad || "un", destino: dest.destino, regla: dest.regla, informadoVendedor: l.informado_vendedor || null });
    }
    if (resto > 0) {
      const dest = await destinoVencidoRv(env, prod ? prod.categoria : "", tabla);
      sinLote.push({ sku, producto: prod ? prod.nombre : sku, categoria: prod ? prod.categoria : "", cantidad: resto, destino: dest.destino, regla: dest.regla + " (sin lote vencido registrado)" });
    }
  }
  const sinEscaneo = vencidos.filter(l => !tomados.has(l.id)).map(l => ({
    filaIndex: l.id, sku: l.sku, producto: l.producto, categoria: l.categoria, fechaVencimiento: l.fecha_vencimiento, cantidadLote: Number(l.cantidad) }));
  return { lineas, sinLote, sinEscaneo };
}
async function accionRevisionVencidosPlan(env, payload) {
  return { ok: true, ...(await planRevisionVencidos(env, (payload && payload.items) || [])) };
}
async function accionRevisionVencidosAplicar(env, payload) {
  payload = payload || {};
  await asegurarColumnaReparto(env);
  const resp = payload.responsable || "";
  const ahora = fechaHoraDDMMAAAA();
  const resultados = [];
  const marca = (l, extra) => JSON.stringify({ retiradas: l.retiradas, destino: l.destino, vendidas: l.vendidas, regla: l.regla, fecha: ahora, por: resp, ...(extra || {}) });
  if (Array.isArray(payload.items) && payload.items.length) {
    const plan = await planRevisionVencidos(env, payload.items);
    for (const l of plan.lineas) {
      try {
        let aviso = "";
        if (l.destino === "pendientes") {
          const r = await accionRevisarLote(env, { filaIndex: l.filaIndex, resultado: "retirado", cantidad: l.retiradas, revisadoPor: resp, motivoTexto: "Retiro por vencimiento (revisión de vencidos)" });
          aviso = r.avisoStock || "";
          await run(env, "UPDATE vencimientos SET reparto_json = ? WHERE id = ?", marca(l), l.filaIndex);
          if (r.filaRestante && l.vendidas > 0) {
            await run(env, "UPDATE vencimientos SET estado='Revisado', motivo_cierre='vendido', fecha_revision=?, revisado_por=?, reparto_json=? WHERE id=?", ahora, resp, marca(l, { cierre: "resto vendido" }), r.filaRestante);
          }
        } else {
          const m = await accionMerma(env, { sku: l.sku, cantidad: l.retiradas, motivo: "vencido", origen: "vencimiento", lote: l.lote, vencFilaIndex: l.filaIndex, responsable: resp });
          aviso = m.avisoStock || "";
          const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", l.filaIndex);
          if (l.retiradas < l.cantidadLote && row) {
            await run(env, "UPDATE vencimientos SET cantidad=?, estado='Revisado', motivo_cierre='merma', fecha_revision=?, revisado_por=?, reparto_json=? WHERE id=?", l.retiradas, ahora, resp, marca(l), l.filaIndex);
            await run(env,
              `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, motivo_cierre, fecha_revision, revisado_por, reparto_json)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
              row.fecha_ingreso, row.sku, row.producto, row.categoria, row.unidad, row.lote, l.cantidadLote - l.retiradas, row.fecha_vencimiento,
              "Revisado", row.prioridad, row.accion, "vendido", ahora, resp, marca(l, { cierre: "resto vendido" }));
          } else {
            await run(env, "UPDATE vencimientos SET estado='Revisado', motivo_cierre='merma', fecha_revision=?, revisado_por=?, reparto_json=? WHERE id=?", ahora, resp, marca(l), l.filaIndex);
          }
        }
        resultados.push({ ok: true, sku: l.sku, producto: l.producto, destino: l.destino, retiradas: l.retiradas, vendidas: l.vendidas, aviso });
      } catch (e) {
        resultados.push({ ok: false, sku: l.sku, producto: l.producto, error: e.message });
      }
    }
    for (const sl of plan.sinLote) {
      try {
        let aviso = "";
        if (sl.destino === "pendientes") {
          const d = await accionDanadoAPendientes(env, { sku: sl.sku, cantidad: sl.cantidad, responsable: resp });
          aviso = d.avisoStock || "";
          await run(env, "UPDATE vencimientos SET accion = 'Vencido — esperando cambio con proveedor', reparto_json = ? WHERE id = ?",
            JSON.stringify({ retiradas: sl.cantidad, destino: "pendientes", vendidas: 0, regla: sl.regla, fecha: ahora, por: resp }), d.filaIndex);
        } else {
          const m = await accionMerma(env, { sku: sl.sku, cantidad: sl.cantidad, motivo: "vencido", origen: "manual", responsable: resp });
          aviso = m.avisoStock || "";
        }
        resultados.push({ ok: true, sku: sl.sku, producto: sl.producto, destino: sl.destino, retiradas: sl.cantidad, vendidas: 0, sinLote: true, aviso });
      } catch (e) {
        resultados.push({ ok: false, sku: sl.sku, producto: sl.producto, error: e.message });
      }
    }
  }
  let cerrados = 0;
  if (Array.isArray(payload.cerrarIds) && payload.cerrarIds.length) {
    for (const id of payload.cerrarIds.map(Number).filter(n => n > 0)) {
      const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
      if (!row || ESTADOS_CERRADOS_VENC.includes(row.estado)) continue;
      const d = _diasHastaVencRv(row.fecha_vencimiento);
      if (d == null || d > 0) continue;
      await run(env, "UPDATE vencimientos SET estado='Revisado', motivo_cierre='vendido', fecha_revision=?, revisado_por=?, reparto_json=? WHERE id=?",
        ahora, resp, JSON.stringify({ retiradas: 0, destino: "vendido", vendidas: Number(row.cantidad), regla: "Sin unidades encontradas en la revisión", fecha: ahora, por: resp }), id);
      cerrados++;
    }
  }
  return { ok: true, resultados, cerrados };
}

async function accionRevisarLote(env, payload) {
  payload = payload || {};
  const fi = Number(payload.filaIndex || payload.id);
  if (!fi) throw new Error("Falta el id del lote");
  const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", fi);
  if (!row) throw new Error("Lote no encontrado");
  const ahora = fechaHoraDDMMAAAA();
  const responsable = payload.revisadoPor || payload.responsable || "";

  if (payload.resultado === "retirado") {
    const cantidadTotal = Number(row.cantidad) || 0;
    const cantidadRetirada = payload.cantidad != null && payload.cantidad !== ""
      ? Number(payload.cantidad) : cantidadTotal;
    if (isNaN(cantidadRetirada) || cantidadRetirada <= 0) throw new Error("La cantidad a retirar debe ser mayor a 0");
    if (cantidadRetirada > cantidadTotal) throw new Error("No puedes retirar más unidades de las que había en el lote (" + cantidadTotal + ")");
    const esParcial = cantidadRetirada < cantidadTotal;
    const cantidadRestante = cantidadTotal - cantidadRetirada;
    let filaRestanteId = null;

    if (esParcial) {
      await run(env, "UPDATE vencimientos SET cantidad=?, estado='Retirado', fecha_retiro=?, revisado_por=? WHERE id=?",
        cantidadRetirada, ahora, responsable, fi);
      const insRestante = await run(env,
        `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, precio_recomendado, costo_usado, costo_origen)
         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
        row.fecha_ingreso, row.sku, row.producto, row.categoria, row.unidad, row.lote, cantidadRestante, row.fecha_vencimiento,
        row.estado, row.prioridad, row.accion, row.precio_recomendado, row.costo_usado, row.costo_origen);
      filaRestanteId = insRestante.meta.last_row_id;
    } else {
      await run(env, "UPDATE vencimientos SET estado='Retirado', fecha_retiro=?, revisado_por=? WHERE id=?",
        ahora, responsable, fi);
    }
    const out = { sku: row.sku, nombre: row.producto, categoria: row.categoria, unidad: row.unidad, lote: row.lote, cantidad: cantidadRetirada, estado: "Retirado", filaRestante: filaRestanteId };
    if (esParcial) out.cantidadRestante = cantidadRestante;

    if (cantidadRetirada > 0) {
      try {
        const it = await get(env, "SELECT * FROM productos WHERE sku = ?", row.sku);
        if (it) {
          const res = await sumarStockLoyverse(env, it, -cantidadRetirada);
          if (res.ok) {
            out.nuevoStock = res.despues;
            await run(env,
              `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable, cantidad)
               VALUES (?,?,?,?,?,?,?,?,?,?)`,
              fechaHoraDDMMAAAA(), "retiro_vencimiento", row.sku, row.producto, row.categoria, it.id_loyverse, res.despues,
              (payload.motivoTexto || "Retiro por vencimiento (pendiente de cambio)") + ": -" + cantidadRetirada + " " + row.unidad + " (" + res.antes + " → " + res.despues + ")",
              responsable, cantidadRetirada);
          } else {
            out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
          }
        } else {
          out.avisoStock = "⚠️ No se encontró el producto en el catálogo para descontar el stock en Loyverse. Revísalo a mano.";
        }
      } catch (e) {
        out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse. Revísalo a mano.";
      }
    }
    return out;
  }

  // Cierre directo (sin pasar por "Retirado"): 'vendido', 'merma' o 'revisado' — motivo_cierre
  // distingue el tipo de cierre para no contar como venta algo que no lo fue.
  let motivoCierre = "vendido";
  if (payload.resultado === "merma") motivoCierre = "merma";
  else if (payload.resultado === "revisado") motivoCierre = "revisado";
  await run(env, "UPDATE vencimientos SET estado='Revisado', motivo_cierre=?, fecha_revision=?, revisado_por=? WHERE id=?",
    motivoCierre, ahora, responsable, fi);
  return { sku: row.sku, nombre: row.producto, categoria: row.categoria, unidad: row.unidad, lote: row.lote, cantidad: row.cantidad, estado: "Revisado" };
}

// POST { action:'marcar_cambiado', payload:{filaIndex,cantidadCambiada?,nuevaFechaVencimiento?,revisadoPor} }
// — portado de Marín 376 (Fase 2). Cierra un lote que estaba "Retirado" porque el
// proveedor ya lo repuso: suma stock real en Loyverse (entrada real — se había
// descontado al retirar) y opcionalmente aplica una fecha de vencimiento nueva (la del
// producto fresco que trajo el proveedor). Protección contra doble clic: si el lote ya
// no está en 'Retirado' (ya se cerró antes), corta ANTES de tocar stock. Admite cambio
// PARCIAL (`cantidadCambiada` menor al total): cierra solo esa cantidad y deja el resto
// en una fila nueva, todavía 'Retirado', para seguir apareciendo en Pendientes.
// ===== Cambio con proveedor: se conserva el cierre por 'cambio' para poder reabrir movimientos viejos =====
let _auditoriaCambioCierraOk = false;
async function asegurarColumnaAuditoriaCambioCierra(env) {
  if (_auditoriaCambioCierraOk) return;
  try { await run(env, "ALTER TABLE auditoria ADD COLUMN cambio_cierra TEXT"); } catch (e) { /* columna ya existe */ }
  _auditoriaCambioCierraOk = true;
}

async function accionMarcarCambiado(env, payload) {
  payload = payload || {};
  const fi = Number(payload.filaIndex || payload.id);
  if (!fi) throw new Error("Falta el id del lote");
  const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", fi);
  if (!row) throw new Error("Lote no encontrado");
  if (row.estado !== "Retirado") throw new Error("Este lote no está en estado 'Retirado' — puede que ya se haya cerrado.");

  const responsable = payload.revisadoPor || payload.responsable || "";
  const cantidadTotal = Number(row.cantidad) || 0;
  const cantidadCambiada = payload.cantidadCambiada != null && payload.cantidadCambiada !== ""
    ? Number(payload.cantidadCambiada) : cantidadTotal;
  if (isNaN(cantidadCambiada) || cantidadCambiada <= 0) throw new Error("La cantidad repuesta debe ser mayor a 0");
  if (cantidadCambiada > cantidadTotal) throw new Error("No puedes marcar más unidades de las que había en el lote (" + cantidadTotal + ")");

  const esParcial = cantidadCambiada < cantidadTotal;
  const cantidadRestante = cantidadTotal - cantidadCambiada;

  let nuevaFechaVencimiento = null;
  if (payload.nuevaFechaVencimiento != null && payload.nuevaFechaVencimiento !== "") {
    if (!parseFechaDDMMAAAA(payload.nuevaFechaVencimiento)) throw new Error("Fecha inválida (usa DD/MM/AAAA)");
    nuevaFechaVencimiento = payload.nuevaFechaVencimiento;
  }
  const fechaCerrada = nuevaFechaVencimiento || row.fecha_vencimiento;

  const stockOut = {};
  if (cantidadCambiada > 0 && !payload.sinSumarStock) {   // sinSumarStock: lo usa recibir_cambio, que ya sumó el stock en la recepción
    try {
      const it = await get(env, "SELECT * FROM productos WHERE sku = ?", row.sku);
      if (it) {
        const res = await sumarStockLoyverse(env, it, cantidadCambiada);
        if (res.ok) {
          stockOut.nuevoStock = res.despues;
          await run(env,
            `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable, cantidad)
             VALUES (?,?,?,?,?,?,?,?,?,?)`,
            fechaHoraDDMMAAAA(), "cambio_confirmado", row.sku, row.producto, row.categoria, it.id_loyverse, res.despues,
            "Cambio confirmado con proveedor: +" + cantidadCambiada + " " + row.unidad + " (" + res.antes + " → " + res.despues + ")",
            responsable, cantidadCambiada);
        } else {
          stockOut.avisoStock = "⚠️ No se pudo sumar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
        }
      } else {
        stockOut.avisoStock = "⚠️ No se encontró el producto en el catálogo para sumar el stock en Loyverse. Revísalo a mano.";
      }
    } catch (e) {
      stockOut.avisoStock = "⚠️ No se pudo sumar el stock en Loyverse. Revísalo a mano.";
    }
  }

  if (esParcial) {
    await run(env, "UPDATE vencimientos SET cantidad=?, fecha_vencimiento=?, estado='Revisado', motivo_cierre='cambiado_proveedor', fecha_revision=?, revisado_por=? WHERE id=?",
      cantidadCambiada, fechaCerrada, fechaHoraDDMMAAAA(), responsable, fi);
    await run(env,
      `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, fecha_retiro)
       VALUES (?,?,?,?,?,?,?,?,'Retirado',?,?,?)`,
      fechaHoraDDMMAAAA(), row.sku, row.producto, row.categoria, row.unidad, row.lote, cantidadRestante, row.fecha_vencimiento,
      row.prioridad, row.accion, row.fecha_retiro || fechaHoraDDMMAAAA());
    return Object.assign({ sku: row.sku, nombre: row.producto, categoria: row.categoria, unidad: row.unidad, lote: row.lote, cantidad: cantidadCambiada, parcial: true, cantidadRestante, fechaVencimiento: fechaCerrada }, stockOut);
  }

  await run(env, "UPDATE vencimientos SET fecha_vencimiento=?, estado='Revisado', motivo_cierre='cambiado_proveedor', fecha_revision=?, revisado_por=? WHERE id=?",
    fechaCerrada, fechaHoraDDMMAAAA(), responsable, fi);
  return Object.assign({ sku: row.sku, nombre: row.producto, categoria: row.categoria, unidad: row.unidad, lote: row.lote, cantidad: row.cantidad, fechaVencimiento: fechaCerrada }, stockOut);
}

// ============================================================
//  DESCUENTOS ACTIVOS (lotes de vencimiento con precio rebajado)
//  Flujo: aplicar descuento (rebaja el precio en Loyverse y marca
//  el lote) → gestionar venta/merma parcial → cierre (manual o
//  automático al agotarse la cantidad, o al vencer sin venderse).
// ============================================================

// Mismos motivos que usa la app hermana (Marín 376) — "otro" se mantiene al final
// solo como red de seguridad para datos viejos/llamadas internas que no manden uno
// de la lista, el formulario de Mermas no lo ofrece como opción.
const MOTIVOS_MERMA_VALIDOS = ["liquidado", "vencido", "dañado", "robo", "consumo_interno", "cambio_proveedor", "otro"];

// Registro de merma — usado tanto por el módulo "Mermas" (registro manual) como por
// el flujo de Descuentos activos, para contabilizar la parte de un lote que no se
// logra vender antes de vencer. El costo sale de Loyverse cuando el producto lo
// tiene cargado; si no, se acepta costoManual (digitado a mano en el formulario).
// Costo escrito a mano en un producto que Loyverse tiene SIN costo: además de usarlo para el
// registro, se guarda en Loyverse (y en D1) para que el producto deje de quedar sin costo.
// Mejor esfuerzo: si Loyverse falla, el registro igual usa el costo escrito.
async function guardarCostoManualEnLoyverse(env, it, costo) {
  if (!it || !it.id_loyverse || !(costo > 0)) return false;
  try {
    await actualizarPrecioCostoLoyverse(env, it.id_loyverse, it.variant_id, null, costo);
    try { await run(env, "UPDATE productos SET costo = ? WHERE sku = ?", costo, String(it.sku)); } catch (e) { /* el webhook lo refleja igual */ }
    await logMsg(env, "💲 Costo guardado en Loyverse desde Merma: " + it.nombre + " · $" + costo);
    return true;
  } catch (e) {
    await logMsg(env, "⚠️ No se pudo guardar el costo en Loyverse (" + it.nombre + "): " + e.message);
    return false;
  }
}

async function accionMerma(env, payload) {
  payload = payload || {};
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", String(payload.sku || "").trim());
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + payload.sku);

  const cantidad = Number(payload.cantidad);
  if (!cantidad || cantidad <= 0) throw new Error("Cantidad inválida para " + it.nombre);

  const responsable = String(payload.responsable || "").trim();
  if (!responsable) throw new Error("Indica el usuario responsable");

  const unidad = it.sold_by_weight ? "kg" : "un";
  const costoLoyverse = Number(it.costo) || 0;
  const costoManual = Number(payload.costoManual) || 0;
  // El costo de Loyverse manda siempre que exista — el manual es solo un respaldo
  // para productos que todavía no lo tienen cargado ahí.
  const costoUnit = costoLoyverse > 0 ? costoLoyverse : costoManual;
  if (!(costoLoyverse > 0) && costoManual > 0) await guardarCostoManualEnLoyverse(env, it, costoManual);
  const costoTotal = Math.round(cantidad * costoUnit);
  const motivo = MOTIVOS_MERMA_VALIDOS.includes(payload.motivo) ? payload.motivo : "otro";
  const origen = payload.origen === "vencimiento" ? "vencimiento" : "manual";
  const fecha = fechaDDMMAAAA();

  const insertRes = await run(env,
    `INSERT INTO mermas (fecha, sku, producto, categoria, unidad, lote, cantidad, costo_unitario, costo_total, motivo, estado_costo, responsable, origen)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    fecha, it.sku, it.nombre, it.categoria, unidad, payload.lote || "", cantidad,
    costoUnit, costoTotal, motivo, costoUnit ? "OK" : "⚠️ SIN COSTO", responsable, origen);

  const out = {
    id: insertRes.meta.last_row_id, filaIndex: insertRes.meta.last_row_id, fecha, sku: it.sku, nombre: it.nombre,
    categoria: it.categoria, unidad, cantidad, costoUnitario: costoUnit, costoTotal, motivo,
    costoDesdeLoyverse: costoLoyverse > 0, responsable
  };

  // Descuenta stock en Loyverse sobre el valor REAL (sin recortar el punto de partida
  // — el tope-en-0 es exclusivo de recepción, ver sumarStockLoyverse) — si falla, la
  // merma ya quedó guardada igual, solo se avisa para revisarlo a mano.
  try {
    const res = await sumarStockLoyverse(env, it, -cantidad);
    if (res.ok) out.nuevoStock = res.despues;
    else out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
  } catch (e) {
    out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse. Revísalo a mano.";
  }

  return out;
}

// GET /?action=historial_mermas[&sku=XXXX][&dias=30][&limit=200]  →  historial de
// mermas registradas, más reciente primero. `dias` filtra en JS sobre el campo
// `fecha` (texto DD/MM/AAAA, igual que vencimientos/auditoría — no se puede
// comparar como texto en SQL, por eso se usa parseFechaDDMMAAAA aquí igual que en
// diasRestantes()).
async function historialMermas(env, { sku, dias, limit } = {}) {
  let sql = "SELECT * FROM mermas WHERE 1=1";
  const params = [];
  const skuLimpio = String(sku || "").trim();
  if (skuLimpio) { sql += " AND sku = ?"; params.push(skuLimpio); }
  sql += " ORDER BY id DESC LIMIT ?";
  const tope = Math.min(Number(limit) || 200, 500);
  params.push(tope);
  const { results } = await env.DB.prepare(sql).bind(...params).all();

  let lista = results;
  const diasNum = Number(dias) || 0;
  if (diasNum > 0) {
    const desde = new Date(Date.now() - diasNum * 86400000);
    lista = lista.filter(r => {
      const d = parseFechaDDMMAAAA(r.fecha);
      return d && d >= desde;
    });
  }

  const totalCosto = lista.reduce((s, r) => s + (Number(r.costo_total) || 0), 0);
  const totalCantidad = lista.reduce((s, r) => s + (Number(r.cantidad) || 0), 0);
  return { lista, totalCosto, totalCantidad, total: lista.length };
}

// POST { action:'merma_motivo', payload:{id,motivo,responsable} }  →  corrige el
// motivo de una merma ya registrada (ej. se anotó "vencido" y en realidad fue
// "dañado"). Mismo estilo que vencimiento_estado, pero acá NO se vuelve a tocar el
// stock en Loyverse — eso ya se descontó al registrar la merma, esto solo corrige
// la clasificación para los reportes. Queda registrado en `auditoria` para trazar
// quién corrigió y cuándo.
async function accionMermaMotivo(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id de la merma");

  const motivo = String(payload.motivo || "").trim();
  if (!MOTIVOS_MERMA_VALIDOS.includes(motivo)) throw new Error("Motivo inválido: " + motivo);

  const responsable = String(payload.responsable || "").trim();
  if (!responsable) throw new Error("Indica el usuario responsable");

  const merma = await get(env, "SELECT * FROM mermas WHERE id = ?", id);
  if (!merma) throw new Error("Merma no encontrada");

  await run(env, "UPDATE mermas SET motivo = ? WHERE id = ?", motivo, id);

  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "correccion_motivo_merma", merma.sku, merma.producto, merma.categoria, null, null,
    "Corrección de motivo de merma #" + id + ": " + merma.motivo + " → " + motivo, responsable);

  return { id, sku: merma.sku, nombre: merma.producto, motivoAnterior: merma.motivo, motivo };
}

// POST { action:'eliminar_merma', payload:{filaIndex} } (portado de Marín 376) →
// deshace una merma registrada por error: restaura el stock descontado en Loyverse
// (reusa sumarStockLoyverse, sin el tope-en-0 de recepción) y borra el registro.
async function accionEliminarMerma(env, payload) {
  const fi = Number((payload && payload.filaIndex) || 0);
  if (!fi) throw new Error("Falta el identificador de la merma");
  const row = await get(env, "SELECT * FROM mermas WHERE id = ?", fi);
  if (!row) throw new Error("Merma no encontrada");

  let stockNuevo = null, avisoStock = null;
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", row.sku);
  if (it) {
    try {
      const res = await sumarStockLoyverse(env, it, row.cantidad);
      if (res.ok) stockNuevo = res.despues;
      else avisoStock = "⚠️ No se pudo restaurar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
    } catch (e) {
      avisoStock = "⚠️ No se pudo restaurar el stock en Loyverse. Revísalo a mano.";
    }
  } else {
    avisoStock = "⚠️ El producto ya no existe en el catálogo — no se pudo restaurar el stock, solo se borró el registro.";
  }

  await run(env, "DELETE FROM mermas WHERE id = ?", fi);
  return { filaIndex: fi, sku: row.sku, cantidadRevertida: row.cantidad, stockNuevo, avisoStock };
}

// POST { action:'aplicar_descuento_vencimiento', payload:{id,precio,responsable} }
// Reutiliza accionEditarProducto para sincronizar el precio con Loyverse (misma
// función que usa Ficha de producto) — acá solo se decide CUÁNDO llamarla y qué
// guardar en vencimientos, sin reimplementar nada de la comunicación con Loyverse.
async function accionAplicarDescuentoVencimiento(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del lote");
  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");
  if (lote.descuento_activo) throw new Error("Este lote ya tiene un descuento activo");

  const precio = Number(payload.precio);
  if (!precio || precio <= 0) throw new Error("Precio inválido");

  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", lote.sku);
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + lote.sku);
  const precioOriginal = it.precio;

  const resPrecio = await accionEditarProducto(env, { sku: lote.sku, precio, responsable: payload.responsable || "" });

  await run(env,
    `UPDATE vencimientos SET descuento_activo=1, precio_original=?, precio_aplicado=?, cant_vendida_desc=0, cant_merma_desc=0, fecha_descuento_aplicado=? WHERE id=?`,
    precioOriginal, resPrecio.precio, fechaHoraDDMMAAAA(), id);

  return { ok: true, sku: lote.sku, nombre: lote.producto, precioOriginal, precioAplicado: resPrecio.precio };
}

// GET /?action=descuentos_activos — lista de lotes con descuento aplicado y
// todavía en gestión (sin cerrar).
async function repDescuentosActivos(env) {
  const { results } = await env.DB.prepare(
    "SELECT * FROM vencimientos WHERE descuento_activo = 1 AND sku IS NOT NULL ORDER BY (fecha_vencimiento = '') ASC, fecha_vencimiento ASC"
  ).all();
  return results.map(r => ({
    id: r.id, sku: r.sku, nombre: r.producto, categoria: r.categoria, unidad: r.unidad,
    lote: r.lote, cantidad: r.cantidad, fechaVencimiento: r.fecha_vencimiento,
    precioOriginal: r.precio_original, precioAplicado: r.precio_aplicado,
    cantVendida: r.cant_vendida_desc || 0, cantMerma: r.cant_merma_desc || 0,
    fechaDescuentoAplicado: r.fecha_descuento_aplicado,
    diasRestantes: diasRestantes(r.fecha_vencimiento)
  }));
}

// POST { action:'registrar_gestion_descuento', payload:{id,cantidadVendida,cantidadMerma,responsable} }
// Anota cantidad vendida y/o en merma sobre un lote con descuento activo, SIN
// cerrarlo — salvo que con este movimiento se agote la cantidad total del lote
// (vendida+merma >= cantidad), en cuyo caso se cierra automático a Historial.
async function accionRegistrarGestionDescuento(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del lote");
  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");
  if (!lote.descuento_activo) throw new Error("Este lote no tiene un descuento activo");

  const sumaVendida = Math.max(0, Number(payload.cantidadVendida) || 0);
  const sumaMerma = Math.max(0, Number(payload.cantidadMerma) || 0);
  if (sumaVendida <= 0 && sumaMerma <= 0) throw new Error("Indica una cantidad vendida o en merma");

  const nuevaVendida = (Number(lote.cant_vendida_desc) || 0) + sumaVendida;
  const nuevaMerma = (Number(lote.cant_merma_desc) || 0) + sumaMerma;

  let avisoStockMerma = null;
  if (sumaMerma > 0) {
    try {
      const resMerma = await accionMerma(env, {
        sku: lote.sku, cantidad: sumaMerma, motivo: "vencido", origen: "vencimiento",
        responsable: payload.responsable || ""
      });
      if (resMerma.avisoStock) avisoStockMerma = resMerma.avisoStock;
    } catch (e) {
      avisoStockMerma = "⚠️ La merma no se pudo registrar del todo: " + e.message;
    }
  }

  await run(env, "UPDATE vencimientos SET cant_vendida_desc=?, cant_merma_desc=? WHERE id=?", nuevaVendida, nuevaMerma, id);

  const totalGestionado = nuevaVendida + nuevaMerma;
  if (totalGestionado >= Number(lote.cantidad)) {
    const cierre = await accionCerrarGestionDescuento(env, { id, responsable: payload.responsable || "", motivo: "agotado" });
    return { ...cierre, cerrado: true, cantVendida: nuevaVendida, cantMerma: nuevaMerma, cantidadTotal: lote.cantidad, avisoStock: avisoStockMerma };
  }
  return { ok: true, sku: lote.sku, cantVendida: nuevaVendida, cantMerma: nuevaMerma, cantidadTotal: lote.cantidad, cerrado: false, avisoStock: avisoStockMerma };
}

// POST { action:'cerrar_gestion_descuento', payload:{id,responsable} } — cierre
// manual explícito, o automático cuando se agota la cantidad. Pasa el lote a
// Historial (estado='Revisado', igual que el resto de cierres) conservando los
// acumulados de vendido/merma.
async function accionCerrarGestionDescuento(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del lote");
  const lote = await get(env, "SELECT * FROM vencimientos WHERE id = ?", id);
  if (!lote) throw new Error("Lote no encontrado");
  if (!lote.descuento_activo) throw new Error("Este lote no tiene un descuento activo");

  const motivo = payload.motivo === "agotado" ? "descuento_agotado" : "descuento_cerrado_manual";
  await run(env,
    "UPDATE vencimientos SET estado='Revisado', descuento_activo=0, motivo_cierre=?, fecha_revision=?, revisado_por=? WHERE id=?",
    motivo, fechaHoraDDMMAAAA(), payload.responsable || "", id);

  return { ok: true, sku: lote.sku, nombre: lote.producto, estado: "Revisado", motivo };
}

// action=precios_pendientes_restaurar (portado de Marín 376) — lotes cerrados por
// "agotado" o "Cerrar gestión" cuyo precio de descuento nunca volvió a Loyverse (se
// detecta comparando el precio actual del producto con el precio_aplicado guardado:
// si siguen iguales, lo más probable es que nunca se restauró).
async function repPreciosPendientesRestaurar(env) {
  const { results } = await env.DB.prepare(
    "SELECT v.*, p.precio AS precio_actual FROM vencimientos v JOIN productos p ON p.sku = v.sku " +
    "WHERE v.descuento_activo = 0 AND v.motivo_cierre IN ('descuento_agotado','descuento_cerrado_manual') " +
    "AND v.precio_original IS NOT NULL AND v.precio_aplicado IS NOT NULL " +
    "AND ABS(p.precio - v.precio_aplicado) < 0.5 ORDER BY v.fecha_revision DESC LIMIT 100"
  ).all();
  return results.map(r => ({
    filaIndex: r.id, sku: r.sku, nombre: r.producto,
    precioOriginal: r.precio_original, precioAplicado: r.precio_aplicado, precioActual: r.precio_actual,
    fechaCierre: r.fecha_revision
  }));
}

// POST { action:'restaurar_precio_descuento', payload:{filaIndex,responsable} } →
// restaura a mano el precio original de un lote detectado por precios_pendientes_restaurar
// (reusa accionEditarProducto, mismo mecanismo que ya usa chequearYRevertirDescuentosVencidos).
async function accionRestaurarPrecioDescuento(env, payload) {
  payload = payload || {};
  const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", Number(payload.filaIndex));
  if (!row) throw new Error("Lote no encontrado");
  if (row.precio_original == null) throw new Error("Este lote no tiene un precio original guardado para restaurar");
  await accionEditarProducto(env, { sku: row.sku, precio: row.precio_original, responsable: payload.responsable || "manual" });
  if (row.descuento_activo) {
    await run(env,
      "UPDATE vencimientos SET estado='Revisado', descuento_activo=0, motivo_cierre='vencido_con_descuento', fecha_revision=?, revisado_por=? WHERE id=?",
      fechaHoraDDMMAAAA(), payload.responsable || "manual", row.id);
  }
  return { sku: row.sku, nombre: row.producto };
}

// Corre desde scheduled() (mismo cron de las 8:00/15:00) — un lote con
// descuento_activo=1 cuya fecha_vencimiento ya pasó se considera "no se vendió a
// tiempo ni con rebaja": se restaura el precio normal en Loyverse y se cierra a
// Historial. No se vuelve a aplicar descuento sobre ese lote.
async function chequearYRevertirDescuentosVencidos(env) {
  const { results: rows } = await env.DB.prepare("SELECT * FROM vencimientos WHERE descuento_activo = 1 AND sku IS NOT NULL").all();
  let revertidos = 0;
  for (const row of rows) {
    const dias = diasRestantes(row.fecha_vencimiento);
    if (dias == null || dias >= 0) continue; // sin fecha, o todavía no vence — sigue en Descuentos activos
    try {
      if (row.precio_original != null) {
        await accionEditarProducto(env, { sku: row.sku, precio: row.precio_original, responsable: "sistema (auto-reversión por vencimiento)" });
      }
      await run(env,
        "UPDATE vencimientos SET estado='Revisado', descuento_activo=0, motivo_cierre='vencido_con_descuento', fecha_revision=?, revisado_por=? WHERE id=?",
        fechaHoraDDMMAAAA(), "sistema (auto-reversión por vencimiento)", row.id);
      revertidos++;
    } catch (e) {
      await logMsg(env, "⚠️ Error al revertir descuento vencido de " + row.producto + ": " + e.message);
    }
  }
  if (revertidos) await logMsg(env, "↩️ " + revertidos + " descuento(s) revertido(s) por vencimiento (precio normal restaurado)");
  return revertidos;
}

// ============================================================
//  SINCRONIZACIÓN MANUAL DE VENTAS (Módulo 4 — Armar pedido)
//  El día a día se alimenta solo con el webhook receipts.update
//  (tiempo real, sin golpear la API). Esta función es para el
//  historial previo a instalar el webhook, o para rellenar un
//  hueco puntual — se dispara a mano con el botón "Actualizar
//  ventas", nunca de forma automática/periódica.
// ============================================================
// Historial de TODOS los lotes ingresados (más recientes primero), con cualquier estado — a
// diferencia de la lista de vencimientos activos, que solo trae lo que sigue por revisar.
// Paginado y con búsqueda simple por producto/código/proveedor (cada palabra debe aparecer).
// Filtros: todos, con_fecha, sin_fecha, activos (no cerrados), cerrados (Revisado/Retirado).
async function repLotesIngresados(env, qtxt, filtro, limite, desplazamiento) {
  limite = Math.max(1, Math.min(100, Number(limite) || 50));
  desplazamiento = Math.max(0, Number(desplazamiento) || 0);
  const cond = [], params = [];
  String(qtxt || "").toLowerCase().split(/\s+/).filter(Boolean).slice(0, 6).forEach(w => {
    cond.push("(LOWER(COALESCE(producto,'')) LIKE ? OR LOWER(COALESCE(sku,'')) LIKE ? OR LOWER(COALESCE(categoria,'')) LIKE ?)");
    const pat = "%" + w.replace(/[%_]/g, "") + "%";
    params.push(pat, pat, pat);
  });
  if (filtro === "con_fecha") cond.push("COALESCE(fecha_vencimiento,'') <> ''");
  else if (filtro === "sin_fecha") cond.push("COALESCE(fecha_vencimiento,'') = ''");
  else if (filtro === "cerrados") cond.push("estado IN ('Revisado','Retirado')");
  else if (filtro === "activos") cond.push("COALESCE(estado,'') NOT IN ('Revisado','Retirado')");
  const where = cond.length ? "WHERE " + cond.join(" AND ") : "";
  const total = (await get(env, "SELECT COUNT(*) AS n FROM vencimientos " + where, ...params)).n;
  const { results: filas } = await env.DB.prepare(
    "SELECT id, fecha_ingreso, sku, producto, categoria, unidad, cantidad, fecha_vencimiento, estado, motivo_cierre FROM vencimientos " +
    where + " ORDER BY id DESC LIMIT ? OFFSET ?").bind(...params, limite, desplazamiento).all();
  return {
    total, hayMas: desplazamiento + filas.length < total,
    lotes: filas.map(f => ({
      id: f.id, fechaIngreso: f.fecha_ingreso || "", sku: f.sku, producto: f.producto || "", categoria: f.categoria || "",
      unidad: f.unidad || "un", cantidad: f.cantidad, fechaVencimiento: f.fecha_vencimiento || "", estado: f.estado || "",
      motivoCierre: f.motivo_cierre || ""
    }))
  };
}

// Revisa TODO el catálogo de Loyverse y deja disponibles para la venta (en esta tienda) los productos
// que están marcados como NO disponibles — no aparecen en el buscador de la caja. Solo toca los que
// tienen una entrada de tienda con available_for_sale=false (los que no tienen entrada para la tienda
// se informan aparte y no se modifican). Sin `aplicar` solo informa; con `aplicar` arregla de a
// `limite` productos por llamada (para no pasarse del límite de llamadas del Worker) y devuelve
// cuántos faltan, así la app repite hasta terminar. Nunca reenvía el stock del producto.
async function accionDisponibilidadMasiva(env, payload) {
  payload = payload || {};
  const aplicar = !!payload.aplicar;
  const limite = Math.max(1, Math.min(30, Number(payload.limite) || 25));
  const STOREID = (await obtenerStoreId(env)).storeId;
  const items = await loyverseGetAll(env, "/items", "items");
  const malos = [];
  let sinTienda = 0;
  items.forEach(it => {
    let malo = false;
    (it.variants || []).forEach(v => {
      const t = (v.stores || []).find(s => s.store_id === STOREID);
      if (!t) sinTienda++;
      else if (t.available_for_sale === false) malo = true;
    });
    if (malo) malos.push(it);
  });
  const lista = malos.map(it => ({ sku: (it.variants && it.variants[0] && it.variants[0].sku) || "", nombre: it.item_name || "" }));
  if (!aplicar) return { total: items.length, noDisponibles: malos.length, sinTienda, productos: lista.slice(0, 200) };
  const lote = malos.slice(0, limite);
  const reparados = [], fallidos = [];
  for (const it of lote) {
    try {
      (it.variants || []).forEach(v => {
        delete v.in_stock;
        (v.stores || []).forEach(st => {
          delete st.in_stock;
          if (st.store_id === STOREID) st.available_for_sale = true;
        });
      });
      await loyversePost(env, "/items", it);
      reparados.push(it.item_name || "");
    } catch (e) { fallidos.push((it.item_name || "") + ": " + e.message); }
  }
  await logMsg(env, "🛠️ Disponibilidad masiva: " + reparados.length + " producto(s) dejados disponibles para la venta" +
    (fallidos.length ? " · " + fallidos.length + " con error" : "") + " · quedan " + Math.max(0, malos.length - reparados.length - fallidos.length));
  return { total: items.length, noDisponibles: malos.length, reparados: reparados.length, fallidos, restantes: Math.max(0, malos.length - lote.length) };
}

async function accionSyncVentas(env, dias) {
  const diasBack = Number(dias) || 14;
  const { storeId } = await obtenerStoreId(env);
  const desde = new Date(Date.now() - diasBack * 86400000);

  const receipts = await loyverseGetAll(env, "/receipts", "receipts", {
    store_id: storeId,
    created_at_min: desde.toISOString(),
    created_at_max: new Date().toISOString()
  });

  const procesados = await aplicarVentas(env, receipts);
  return { recibos: receipts.length, lineasGuardadas: procesados, dias: diasBack };
}

// ---- Respaldo de los webhooks: ventas y stock al día aunque el aviso de Loyverse llegue tarde ----
// El webhook (receipts.update / inventory_levels.update) normalmente llega en ~10 s, pero hay días
// en que Loyverse lo atrasa 30-40 min (se vio con los fiados). Mientras la app está abierta, cada
// consulta del dashboard (cada pocos segundos) dispara en SEGUNDO PLANO (ctx.waitUntil, sin hacer
// esperar la respuesta) un repaso contra la API de Loyverse:
//  - Ventas/fiados: recibos de las últimas 3 h que todavía no están en `ventas` (y con más de 15 s,
//    para no pisarse con el webhook que viene en camino) se procesan con los MISMOS handlers del
//    webhook (aplicarVentas es upsert por receipt+sku; procesarFiadosDeReceipts es idempotente).
//  - Stock: se baja el inventario y solo las filas que difieren de D1 pasan por
//    aplicarCambiosInventario (mismo handler del webhook, incluida la detección de "Recién llegado").
// Cada parte tiene su propio throttle y nunca corre dos veces a la vez en la misma instancia.
let _respVentasUlt = 0, _respStockUlt = 0, _respEnCurso = false;
const _respVistos = new Set();
async function respaldoLoyverseSegundoPlano(env) {
  if (_respEnCurso) return;
  _respEnCurso = true;
  try {
    const ahora = Date.now();
    if (ahora - _respVentasUlt >= 30000) {
      _respVentasUlt = ahora;
      try {
        const { storeId } = await obtenerStoreId(env);
        const recibos = await loyverseGetAll(env, "/receipts", "receipts", {
          store_id: storeId, created_at_min: new Date(ahora - 3 * 3600 * 1000).toISOString()
        });
        const viejos = recibos.filter(r => (r.receipt_number || r.id) && !_respVistos.has(String(r.receipt_number || r.id)) &&
          Date.parse(r.created_at || r.receipt_date || 0) <= ahora - 15000);
        if (viejos.length) {
          // Se buscan solo los recibos pendientes por su clave (receipt_id). La versión anterior (DISTINCT receipt_id ... WHERE fecha_venta >= ?)
          // hacía que SQLite recorriera el índice completo (≈43 mil filas por consulta) y agotaba la cuota diaria de lecturas de D1.
          const ids = viejos.map(r => String(r.receipt_number || r.id));
          const enD1 = new Set();
          for (let i = 0; i < ids.length; i += 90) {
            const lote = ids.slice(i, i + 90);
            const { results } = await env.DB.prepare("SELECT DISTINCT receipt_id FROM ventas WHERE receipt_id IN (" + lote.map(() => "?").join(",") + ")").bind(...lote).all();
            (results || []).forEach(x => enD1.add(String(x.receipt_id)));
          }
          const faltan = viejos.filter(r => !enD1.has(String(r.receipt_number || r.id)));
          viejos.forEach(r => _respVistos.add(String(r.receipt_number || r.id)));
          if (_respVistos.size > 5000) _respVistos.clear();
          if (faltan.length) {
            await Promise.all([aplicarVentas(env, faltan), procesarFiadosDeReceipts(env, faltan)]);
            await marcarCatalogoActualizado(env, soloVentasNuevas(faltan));
            await logMsg(env, "🛟 Respaldo de ventas: " + faltan.length + " recibo(s) que el webhook no había entregado");
          }
        }
      } catch (e) { await logMsg(env, "⚠️ Respaldo de ventas falló: " + e.message); }
    }
    if (Date.now() - _respStockUlt >= 60000) {
      _respStockUlt = Date.now();
      try {
        const { storeId } = await obtenerStoreId(env);
        const inv = await loyverseGetAll(env, "/inventory", "inventory_levels", { store_id: storeId });
        const { results } = await env.DB.prepare("SELECT variant_id, stock FROM productos WHERE variant_id IS NOT NULL").all();
        const actual = {};
        (results || []).forEach(f => { actual[f.variant_id] = f.stock; });
        const distintos = inv.filter(x => x.variant_id && x.in_stock != null && (x.variant_id in actual) &&
          Number(actual[x.variant_id]) !== Number(x.in_stock));
        if (distintos.length) {
          await aplicarCambiosInventario(env, distintos);
          await marcarCatalogoActualizado(env, true);
          await logMsg(env, "🛟 Respaldo de stock: " + distintos.length + " producto(s) corregidos desde Loyverse");
        }
      } catch (e) { await logMsg(env, "⚠️ Respaldo de stock falló: " + e.message); }
    }
  } finally { _respEnCurso = false; }
}

// Ventas de los últimos N días por sku — usado para armar el mapa v7/v14 que se
// suma al catálogo compacto. Lee solo D1 (rápido, no toca la API de Loyverse).
async function ventasPorSku(env, dias) {
  const desde = fechaISO(new Date(Date.now() - dias * 86400000));
  const { results } = await env.DB.prepare(
    "SELECT sku, SUM(cantidad) as total FROM ventas WHERE fecha_venta >= ? GROUP BY sku"
  ).bind(desde).all();
  const mapa = {};
  results.forEach(r => { mapa[r.sku] = r.total || 0; });
  return mapa;
}

// Resumen de ventas por sku (u_all/u7/u14/u30/u90/rev/prof) en una sola consulta —
// equivalente a la vista vw_ventas_resumen de Marín, pero calculado sobre la tabla
// `ventas` de Argomedo (histórico completo, nunca se purga) en vez de una tabla
// separada de ventas diarias. rev/prof solo son reales desde que se agregaron las
// columnas venta/utilidad (Fase 1) — antes de eso quedan en 0 para esas filas viejas.
// El resumen de ventas por producto recorre toda la tabla `ventas` y cada carga del dashboard lo pedía de nuevo. Ahora se
// parte en dos: los días ANTERIORES a hoy (cambian casi nunca) se guardan 10 minutos en memoria, y HOY se lee en vivo y
// se suma. Así una venta nueva se ve al instante y la lectura sigue siendo barata.
let _vrHist = { t: 0, hoy: "", datos: null };
async function ventasResumenConCache(env) {
  const ahora = Date.now();
  const hoy = fechaISO(new Date(ahora));
  if (!_vrHist.datos || _vrHist.hoy !== hoy || ahora - _vrHist.t > 600000) {
    const d7 = fechaISO(new Date(ahora - 7 * 86400000)), d14 = fechaISO(new Date(ahora - 14 * 86400000));
    const d30 = fechaISO(new Date(ahora - 30 * 86400000)), d90 = fechaISO(new Date(ahora - 90 * 86400000));
    const { results } = await env.DB.prepare(
      `SELECT sku,
         SUM(cantidad) AS u_all,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u7,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u14,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u30,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u90,
         SUM(venta) AS rev, SUM(utilidad) AS prof
       FROM ventas WHERE fecha_venta < ? GROUP BY sku`
    ).bind(d7, d14, d30, d90, hoy).all();
    _vrHist = { t: ahora, hoy, datos: results || [] };
  }
  const { results: hoyRows } = await env.DB.prepare(
    "SELECT sku, SUM(cantidad) AS u, SUM(venta) AS rev, SUM(utilidad) AS prof FROM ventas WHERE fecha_venta >= ? GROUP BY sku"
  ).bind(hoy).all();
  const out = {};
  _vrHist.datos.forEach(r => { out[r.sku] = { sku: r.sku, u_all: r.u_all || 0, u7: r.u7 || 0, u14: r.u14 || 0, u30: r.u30 || 0, u90: r.u90 || 0, rev: r.rev || 0, prof: r.prof || 0 }; });
  (hoyRows || []).forEach(r => {
    const o = out[r.sku] || (out[r.sku] = { sku: r.sku, u_all: 0, u7: 0, u14: 0, u30: 0, u90: 0, rev: 0, prof: 0 });
    const u = r.u || 0;
    o.u_all += u; o.u7 += u; o.u14 += u; o.u30 += u; o.u90 += u; o.rev += r.rev || 0; o.prof += r.prof || 0;
  });
  return Object.values(out);
}
async function ventasResumenTodas(env) {
  const ahora = Date.now();
  const d7 = fechaISO(new Date(ahora - 7 * 86400000));
  const d14 = fechaISO(new Date(ahora - 14 * 86400000));
  const d30 = fechaISO(new Date(ahora - 30 * 86400000));
  const d90 = fechaISO(new Date(ahora - 90 * 86400000));
  const { results } = await env.DB.prepare(
    `SELECT sku,
       SUM(cantidad) AS u_all,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u7,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u14,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u30,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u90,
       SUM(venta) AS rev,
       SUM(utilidad) AS prof
     FROM ventas GROUP BY sku`
  ).bind(d7, d14, d30, d90).all();
  return results || [];
}

// ============================================================
//  PAYLOAD DEL DASHBOARD (GET sin action) — arma TODO el estado inicial que
//  necesita el frontend de Marín para arrancar: catálogo, ventas resumidas,
//  pendientes, proveedores extra, riesgo excluido, favoritos, multiplos,
//  empaques, palabras. Sin esto la app no carga (ver plan "FASE 1").
//  Adaptado del payloadDashboard de Marín 376 a que `productos.proveedor` es
//  TEXT en Argomedo (no FK) y a la tabla `ventas` propia (histórico completo,
//  nunca se purga, a diferencia de la `ventas_diarias` rodante de Marín).
// ============================================================
// Fila de un producto tal como la recibe la app (la usan el panel completo y el de cambios).
function filaItemPanel(p, proveedorNombrePorId) {
  return {
    id: p.id_loyverse, vid: p.variant_id || "", ref: p.sku, nombre: p.nombre,
    prov: p.proveedor || "SIN PROVEEDOR", cat: p.categoria || "", costo: p.costo || 0, precio: p.precio || 0,
    stock: p.stock, track: !!p.track_stock, barcode: p.barcode || "", peso: !!p.sold_by_weight,
    creado: p.fecha_creacion || null, descripcion: p.descripcion || "", imagen: p.imagen_url || "",
    proveedorId: p.proveedor_id || null,
    proveedorNombre: p.proveedor_id ? (proveedorNombrePorId[p.proveedor_id] || null) : null,
    sector: p.sector || null
  };
}
async function mapaNombresProveedores(env) {
  const { results: proveedoresRows } = await env.DB.prepare("SELECT id, nombre FROM proveedores").all();
  const m = {}; (proveedoresRows || []).forEach(pr => { m[pr.id] = pr.nombre; });
  return m;
}

// Secciones chicas del panel. Cada una se arma igual en el panel completo y en el de cambios (que la reenvía entera
// cuando su tabla cambió). Si una consulta falla, el panel sigue funcionando, solo sin esa sección esta vez.
const SECCIONES_PANEL = ["pendientes", "provsIds", "riesgo", "favoritos", "multiplos"];
async function seccionPanel(env, nombre, proveedorNombrePorId) {
  if (nombre === "pendientes") {
    // Pedidos pendientes: para que el frontend avise "ya pedido" sin una consulta extra por producto.
    let pendientesRows = [];
    try {
      const { results } = await env.DB.prepare(
        "SELECT sku, barcode, COALESCE(nombre, producto) AS nombre, proveedor, cantidad, canal, fecha, costo_unitario, costo_total, fecha_llegada_estimada, estado FROM pedidos_pendientes"
      ).all();
      pendientesRows = results || [];
    } catch (err) { /* tabla recién migrada, sin filas todavía */ }
    return { pendientes: { rows: pendientesRows } };
  }
  if (nombre === "provsIds") {
    // Proveedores extra (multi-proveedor por FK, `producto_proveedor_extra`): sku → [id,...] y sku → [nombre,...].
    // Argomedo no tiene el mecanismo de texto libre de Marín (provsExtra): el frontend cae a prov/proveedorNombre.
    let provsIdsExtraObj = {}, provsNombresExtraObj = {};
    try {
      const { results: extraRows } = await env.DB.prepare("SELECT sku, proveedor_id FROM producto_proveedor_extra").all();
      extraRows.forEach(r => {
        (provsIdsExtraObj[r.sku] = provsIdsExtraObj[r.sku] || []).push(r.proveedor_id);
        const nombreProv = proveedorNombrePorId[r.proveedor_id];
        if (nombreProv) (provsNombresExtraObj[r.sku] = provsNombresExtraObj[r.sku] || []).push(nombreProv);
      });
    } catch (err) { /* sin filas todavía */ }
    return { provsIdsExtra: provsIdsExtraObj, provsNombresExtra: provsNombresExtraObj };
  }
  if (nombre === "riesgo") {
    let riesgoExcluidos = [];
    try { riesgoExcluidos = await repRiesgoExcluidos(env); } catch (err) { /* sin filas todavía */ }
    return { riesgoExcluidos };
  }
  if (nombre === "favoritos") {
    let favoritos = [];
    try { favoritos = await repFavoritos(env); } catch (err) { /* sin filas todavía */ }
    return { favoritos };
  }
  if (nombre === "multiplos") {
    let multiplosObj = {}, empaquesObj = {}, palabrasObj = {};
    try { ({ multiplos: multiplosObj, empaques: empaquesObj, palabras: palabrasObj } = await obtenerMultiplosProducto(env)); }
    catch (err) { /* sin filas todavía */ }
    return { multiplos: multiplosObj, empaques: empaquesObj, palabras: palabrasObj };
  }
  return {};
}

async function payloadDashboard(env, synced, syncMsg) {
  await asegurarTablas(env);
  // Primero el número del registro de cambios (ver asegurarRegistroCambios): lo que cambie mientras se arma este panel
  // queda después de este número, así el próximo ?action=panel_cambios lo trae. Sin registro (p. ej. modo Supabase): null.
  let cambiosCursor = null;
  try { const v = await get(env, "SELECT v FROM panel_version WHERE id = 1"); cambiosCursor = v ? Number(v.v) : null; } catch (e) { /* sin registro */ }
  const { results: productos } = await env.DB.prepare("SELECT * FROM productos").all();
  const proveedorNombrePorId = await mapaNombresProveedores(env);
  const itemsRows = {};
  productos.forEach(p => { itemsRows[p.sku] = filaItemPanel(p, proveedorNombrePorId); });

  const resumen = await ventasResumenConCache(env);
  const ventasRows = {};
  resumen.forEach(r => {
    ventasRows[r.sku] = {
      ref: r.sku, u_all: r.u_all || 0, u7: r.u7 || 0, u14: r.u14 || 0, u30: r.u30 || 0, u90: r.u90 || 0,
      rev: Math.round(r.rev || 0), prof: Math.round(r.prof || 0)
    };
  });

  const hoyISO = fechaISO();
  const { results: ventasHoyRows } = await env.DB.prepare("SELECT DISTINCT sku FROM ventas WHERE fecha_venta = ?").bind(hoyISO).all();
  const hoyRowsObj = {};
  ventasHoyRows.forEach(r => { hoyRowsObj[r.sku] = 1; });

  const secciones = {};
  for (const nombre of SECCIONES_PANEL) Object.assign(secciones, await seccionPanel(env, nombre, proveedorNombrePorId));

  return {
    ok: true,
    version: "v2",
    synced: !!synced,
    syncMsg: syncMsg || "",
    ventasHoy: ventasHoyRows.length,
    items: { rows: itemsRows },
    ventas: { rows: ventasRows, hoy: { fecha: hoyISO, rows: hoyRowsObj } },
    pendientes: secciones.pendientes,
    provsIdsExtra: secciones.provsIdsExtra,
    provsNombresExtra: secciones.provsNombresExtra,
    riesgoExcluidos: secciones.riesgoExcluidos,
    favoritos: secciones.favoritos,
    multiplos: secciones.multiplos,
    empaques: secciones.empaques,
    palabras: secciones.palabras,
    cambiosCursor,
    serverTime: new Date().toISOString()
  };
}

// ============================================================
//  REGISTRO DE CAMBIOS DEL PANEL — la app baja solo lo que cambió
// ============================================================
// Disparadores (triggers) de la propia D1 anotan qué cambió en las tablas del panel, sin importar desde qué parte del
// código se escribió: productos (por sku, solo si cambió algún dato que la app ve), proveedores, ventas de días
// ANTERIORES (las de hoy se mandan siempre) y las tablas de cada sección chica. Cada cambio sube un contador
// (panel_version.v) y deja en panel_cambios la clave con ese número; la tabla no crece sin límite porque cada clave
// ocupa una sola fila. ?action=panel_cambios&desde=N devuelve lo que cambió después de N.
// Se crea con la D1 sin espejo: estas tablas y disparadores no existen en Supabase (la copia sigue igual que siempre).
const COLS_PRODUCTO_PANEL = ["sku", "id_loyverse", "variant_id", "nombre", "categoria", "proveedor", "costo", "precio", "stock",
  "track_stock", "barcode", "sold_by_weight", "fecha_creacion", "descripcion", "imagen_url", "proveedor_id", "sector"];
const TABLAS_SECCION_PANEL = { pedidos_pendientes: "pendientes", producto_proveedor_extra: "provsIds", riesgo_excluidos: "riesgo",
  favoritos: "favoritos", config_multiplo_producto: "multiplos" };
function sentenciasRegistroCambios() {
  const anotar = (tabla, clave) => "UPDATE panel_version SET v = v + 1 WHERE id = 1; INSERT INTO panel_cambios (tabla, clave, v) " +
    "VALUES ('" + tabla + "', " + clave + ", (SELECT v FROM panel_version WHERE id = 1)) " +
    "ON CONFLICT(tabla, clave) DO UPDATE SET v = excluded.v;";   // upsert: un "OR REPLACE" dentro del disparador lo anula la sentencia que lo dispara
  const trg = (nombre, cuando, tabla, cond, cuerpo) => "CREATE TRIGGER IF NOT EXISTS pc2_" + nombre + " AFTER " + cuando + " ON " + tabla +
    (cond ? " WHEN " + cond : "") + " BEGIN " + cuerpo + " END";
  const distinto = COLS_PRODUCTO_PANEL.map(c => "OLD." + c + " IS NOT NEW." + c).join(" OR ");
  const antes = "date('now', '-4 hours')";   // "hoy" en Chile, aproximado hacia atrás (anota de más, nunca de menos)
  const s = [
    "CREATE TABLE IF NOT EXISTS panel_version (id INTEGER PRIMARY KEY CHECK (id = 1), v INTEGER NOT NULL)",
    "INSERT OR IGNORE INTO panel_version (id, v) VALUES (1, 0)",
    "CREATE TABLE IF NOT EXISTS panel_cambios (tabla TEXT NOT NULL, clave TEXT NOT NULL, v INTEGER NOT NULL, PRIMARY KEY (tabla, clave))",
    "CREATE INDEX IF NOT EXISTS idx_panel_cambios_v ON panel_cambios (v)",
    trg("productos_ins", "INSERT", "productos", null, anotar("productos", "NEW.sku")),
    trg("productos_del", "DELETE", "productos", null, anotar("productos", "OLD.sku")),
    trg("productos_upd", "UPDATE", "productos", distinto, anotar("productos", "NEW.sku")),
    trg("productos_sku", "UPDATE", "productos", "OLD.sku IS NOT NEW.sku", anotar("productos", "OLD.sku")),
    trg("proveedores_ins", "INSERT", "proveedores", null, anotar("proveedores", "'*'")),
    trg("proveedores_del", "DELETE", "proveedores", null, anotar("proveedores", "'*'")),
    trg("proveedores_upd", "UPDATE", "proveedores", null, anotar("proveedores", "'*'")),
    trg("ventas_ins", "INSERT", "ventas", "NEW.fecha_venta < " + antes, anotar("ventas", "NEW.sku")),
    trg("ventas_del", "DELETE", "ventas", "OLD.fecha_venta < " + antes, anotar("ventas", "OLD.sku")),
    trg("ventas_upd", "UPDATE", "ventas", "(OLD.fecha_venta < " + antes + " OR NEW.fecha_venta < " + antes + ")", anotar("ventas", "NEW.sku") + " " + anotar("ventas", "OLD.sku"))
  ];
  for (const [tabla, seccion] of Object.entries(TABLAS_SECCION_PANEL))
    for (const cuando of ["INSERT", "UPDATE", "DELETE"]) s.push(trg(tabla + "_" + cuando.toLowerCase(), cuando, tabla, null, anotar("seccion", "'" + seccion + "'")));
  return s;
}
let _registroCambiosListo = false;
async function asegurarRegistroCambios(dbCruda) {
  if (_registroCambiosListo || !dbCruda) return;
  _registroCambiosListo = true;   // un intento por instancia: si falla, la app sigue con el panel completo/liviano
  try {
    // Versión anterior (pc1_): su "OR REPLACE" hacía fallar guardados repetidos del mismo producto. Se reemplaza por pc2_.
    const viejos = (await dbCruda.prepare("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'pc1\\_%' ESCAPE '\\'").all()).results || [];
    if (viejos.length) await dbCruda.batch(viejos.map(t => dbCruda.prepare("DROP TRIGGER IF EXISTS " + t.name)));
    await dbCruda.batch(sentenciasRegistroCambios().map(x => dbCruda.prepare(x)));
  }
  catch (e) { try { await dbCruda.prepare("INSERT INTO logs (fecha, mensaje) VALUES (?, ?)").bind(new Date().toISOString(), "⚠️ Registro de cambios del panel: " + e.message).run(); } catch (_) {} }
}

// Resumen de ventas de algunos skus, calculado igual que ventasResumenConCache (días anteriores + hoy) pero sin caché.
async function resumenVentasDeSkus(env, skus, hoy) {
  const out = {};
  const ahora = Date.now();
  const d7 = fechaISO(new Date(ahora - 7 * 86400000)), d14 = fechaISO(new Date(ahora - 14 * 86400000));
  const d30 = fechaISO(new Date(ahora - 30 * 86400000)), d90 = fechaISO(new Date(ahora - 90 * 86400000));
  for (let i = 0; i < skus.length; i += 90) {
    const parte = skus.slice(i, i + 90), marcas = parte.map(() => "?").join(",");
    const { results: hist } = await env.DB.prepare(
      `SELECT sku,
         SUM(cantidad) AS u_all,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u7,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u14,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u30,
         SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u90,
         SUM(venta) AS rev, SUM(utilidad) AS prof
       FROM ventas WHERE fecha_venta < ? AND sku IN (${marcas}) GROUP BY sku`
    ).bind(d7, d14, d30, d90, hoy, ...parte).all();
    const { results: deHoy } = await env.DB.prepare(
      `SELECT sku, SUM(cantidad) AS u, SUM(venta) AS rev, SUM(utilidad) AS prof FROM ventas WHERE fecha_venta >= ? AND sku IN (${marcas}) GROUP BY sku`
    ).bind(hoy, ...parte).all();
    (hist || []).forEach(r => { out[r.sku] = { sku: r.sku, u_all: r.u_all || 0, u7: r.u7 || 0, u14: r.u14 || 0, u30: r.u30 || 0, u90: r.u90 || 0, rev: r.rev || 0, prof: r.prof || 0 }; });
    (deHoy || []).forEach(r => {
      const o = out[r.sku] || (out[r.sku] = { sku: r.sku, u_all: 0, u7: 0, u14: 0, u30: 0, u90: 0, rev: 0, prof: 0 });
      const u = r.u || 0;
      o.u_all += u; o.u7 += u; o.u14 += u; o.u30 += u; o.u90 += u; o.rev += r.rev || 0; o.prof += r.prof || 0;
    });
  }
  return out;
}

// ?action=panel_cambios&desde=N: lo que cambió en el panel después de N. Los productos y ventas que cambiaron van fila
// por fila (null = ya no existe); las ventas de los vendidos hoy van siempre; las secciones chicas que cambiaron van
// enteras. Si no se puede (sin registro, número desconocido, cambió un proveedor o demasiados productos): completo.
async function payloadCambios(env, desde) {
  let hasta;
  try { const v = await get(env, "SELECT v FROM panel_version WHERE id = 1"); hasta = v ? Number(v.v) : null; } catch (e) { hasta = null; }
  const d = Number(desde);
  if (hasta == null || desde === null || desde === "" || !Number.isFinite(d) || d > hasta) return { ok: true, completo: true, motivo: "sin registro de cambios" };
  const cambios = d === hasta ? [] : ((await env.DB.prepare("SELECT tabla, clave FROM panel_cambios WHERE v > ? AND v <= ?").bind(d, hasta).all()).results || []);
  const skus = new Set(), ventasSkus = new Set(), secs = new Set();
  for (const c of cambios) {
    if (c.tabla === "productos") skus.add(c.clave);
    else if (c.tabla === "ventas") ventasSkus.add(c.clave);
    else if (c.tabla === "seccion") secs.add(c.clave);
    else return { ok: true, completo: true, motivo: "cambió " + c.tabla };
  }
  if (skus.size > 1500) return { ok: true, completo: true, motivo: "muchos productos" };
  const proveedorNombrePorId = skus.size || secs.has("provsIds") ? await mapaNombresProveedores(env) : {};
  const items = {};
  const listaSkus = [...skus];
  listaSkus.forEach(k => { items[k] = null; });
  for (let i = 0; i < listaSkus.length; i += 90) {
    const parte = listaSkus.slice(i, i + 90);
    const { results } = await env.DB.prepare("SELECT * FROM productos WHERE sku IN (" + parte.map(() => "?").join(",") + ")").bind(...parte).all();
    (results || []).forEach(p => { items[p.sku] = filaItemPanel(p, proveedorNombrePorId); });
  }
  const hoyISO = fechaISO();
  const { results: ventasHoyRows } = await env.DB.prepare("SELECT DISTINCT sku FROM ventas WHERE fecha_venta = ?").bind(hoyISO).all();
  const hoyRowsObj = {};
  (ventasHoyRows || []).forEach(r => { hoyRowsObj[r.sku] = 1; ventasSkus.add(r.sku); });
  const resumen = await resumenVentasDeSkus(env, [...ventasSkus], hoyISO);
  const ventasRows = {};
  ventasSkus.forEach(k => {
    const r = resumen[k];
    ventasRows[k] = r ? { ref: r.sku, u_all: r.u_all || 0, u7: r.u7 || 0, u14: r.u14 || 0, u30: r.u30 || 0, u90: r.u90 || 0, rev: Math.round(r.rev || 0), prof: Math.round(r.prof || 0) } : null;
  });
  const secciones = {};
  for (const nombre of SECCIONES_PANEL) if (secs.has(nombre)) Object.assign(secciones, await seccionPanel(env, nombre, proveedorNombrePorId));
  return { ok: true, completo: false, version: "cambios", cursor: hasta, ventasHoy: (ventasHoyRows || []).length, items,
    ventas: { rows: ventasRows, hoy: { fecha: hoyISO, rows: hoyRowsObj } }, secciones, serverTime: new Date().toISOString() };
}


//  buscador con creación rápida (Módulo 3). Se combinan con los
//  valores ya usados en `productos` por si algún producto viejo
//  trae un proveedor/sector que todavía no está en el catálogo.
// ============================================================
// ============================================================
//  PROVEEDORES Y SECTORES — catálogos reutilizables para el
//  buscador con creación rápida (Módulo 3). Se combinan con los
//  valores ya usados en `productos` por si algún producto viejo
//  trae un proveedor/sector que todavía no está en el catálogo.
// ============================================================
async function catalogoProveedoresSectores(env) {
  const [provLookup, provProductos, secLookup, secProductos] = await Promise.all([
    env.DB.prepare("SELECT nombre FROM proveedores").all(),
    env.DB.prepare("SELECT DISTINCT proveedor as nombre FROM productos WHERE proveedor IS NOT NULL AND proveedor != ''").all(),
    env.DB.prepare("SELECT nombre FROM sectores").all(),
    env.DB.prepare("SELECT DISTINCT sector as nombre FROM productos WHERE sector IS NOT NULL AND sector != ''").all(),
  ]);
  const proveedores = [...new Set([...provLookup.results.map(r => r.nombre), ...provProductos.results.map(r => r.nombre)])].sort((a, b) => a.localeCompare(b, "es"));
  const sectores = [...new Set([...secLookup.results.map(r => r.nombre), ...secProductos.results.map(r => r.nombre)])].sort((a, b) => a.localeCompare(b, "es"));
  return { proveedores, sectores };
}

async function accionCrearProveedor(env, payload) {
  // Mayúscula forzada acá también (no solo en el frontend) — es el punto de entrada real,
  // cualquier caller nuevo que se agregue después queda cubierto sin depender de que recuerde
  // forzarMayusculaInput() del lado del cliente.
  const nombre = String((payload || {}).nombre || "").trim().toUpperCase();
  if (!nombre) throw new Error("Falta el nombre del proveedor");
  // Anidado bajo "proveedor" con id incluido (portado de Marín 376) — el frontend
  // (psCrearProveedorInline) lee j.proveedor.id/.nombre; antes esto devolvía {nombre} plano,
  // sin id, así que "Cannot read properties of undefined" reventaba apenas se creaba un
  // proveedor nuevo desde Crear producto/Ficha (el combo "+ Nuevo proveedor").
  const existente = await get(env, "SELECT id, nombre FROM proveedores WHERE nombre = ?", nombre);
  if (existente) return { proveedor: existente, yaExistia: true };
  await run(env, "INSERT INTO proveedores (nombre) VALUES (?)", nombre);
  const creado = await get(env, "SELECT id, nombre FROM proveedores WHERE nombre = ?", nombre);
  return { proveedor: creado };
}

// POST { action:'renombrar_proveedor', payload:{id,nombre} } (portado de Marín 376)
// → renombra un proveedor del catálogo (por id, no por nombre — evita ambigüedad si
// dos filas comparten nombre visible con espacios distintos).
async function accionRenombrarProveedor(env, payload) {
  const id = Number((payload && payload.id) || 0);
  const nombreNuevo = String((payload && payload.nombre) || "").trim().toUpperCase();
  if (!id) throw new Error("Falta el id del proveedor");
  if (!nombreNuevo) throw new Error("Falta el nombre nuevo");
  const actual = await get(env, "SELECT id, nombre FROM proveedores WHERE id = ?", id);
  if (!actual) throw new Error("Ese proveedor no existe");
  const chocaCon = await get(env, "SELECT id FROM proveedores WHERE id != ? AND nombre = ?", id, nombreNuevo);
  if (chocaCon) throw new Error("Ya existe otro proveedor con ese nombre: " + nombreNuevo);
  await run(env, "UPDATE proveedores SET nombre = ? WHERE id = ?", nombreNuevo, id);
  // El nombre principal de producto (productos.proveedor, TEXT) se guarda por copia, no por
  // FK — hay que propagar el renombre ahí también para no dejarlo desactualizado.
  await run(env, "UPDATE productos SET proveedor = ? WHERE proveedor = ?", nombreNuevo, actual.nombre);
  return { proveedor: { id, nombre: nombreNuevo }, nombreAnterior: actual.nombre };
}

// POST { action:'renombrar_sector', payload:{actual,nuevo} } (portado de Marín 376) →
// renombra un sector; si el nombre destino ya existe, se fusionan (los productos del
// sector viejo pasan al nuevo, y el nombre viejo se retira del catálogo).
async function accionRenombrarSector(env, payload) {
  const actualNombre = String((payload && payload.actual) || "").trim();
  const nuevoNombre = String((payload && payload.nuevo) || "").trim().toUpperCase();
  if (!actualNombre) throw new Error("Falta el sector actual");
  if (!nuevoNombre) throw new Error("Falta el nombre nuevo");
  if (actualNombre === nuevoNombre) return { sinCambios: true, productosActualizados: 0 };

  const yaExisteDestino = await get(env, "SELECT id FROM sectores WHERE nombre = ?", nuevoNombre);
  const fusionado = !!yaExisteDestino;
  if (!fusionado) await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", nuevoNombre);

  const { meta } = await run(env, "UPDATE productos SET sector = ? WHERE sector = ?", nuevoNombre, actualNombre);
  await run(env, "DELETE FROM sectores WHERE nombre = ?", actualNombre);
  await run(env, "DELETE FROM sectores_personalizados WHERE nombre = ?", actualNombre);
  if (!fusionado) await run(env, "INSERT OR IGNORE INTO sectores_personalizados (nombre) VALUES (?)", nuevoNombre);

  return { sectorAnterior: actualNombre, sectorNuevo: nuevoNombre, fusionado, productosActualizados: (meta && meta.changes) || 0 };
}

// POST { action:'editar_codigo_barras', payload:{sku,barcode} } (portado de Marín 376)
// → reusa accionEditarProducto (que ya valida duplicados y reenvía a Loyverse), sin
// duplicar esa lógica en una función aparte.
async function accionEditarCodigoBarras(env, payload) {
  const sku = String((payload && payload.sku) || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  return accionEditarProducto(env, { sku, barcode: String((payload && payload.barcode) || "").trim(), responsable: payload && payload.responsable });
}

// POST { action:'crear_categoria', payload:{nombre} } (portado de Marín 376) → crea una
// categoría nueva directo en Loyverse (evita duplicar si ya existe una con ese nombre).
async function accionCrearCategoria(env, payload) {
  const nombre = String((payload && payload.nombre) || "").trim();
  if (!nombre) throw new Error("Falta el nombre de la categoría");
  const existentes = await loyverseGetAll(env, "/categories", "categories");
  const dup = existentes.find(c => String(c.name || "").trim().toUpperCase() === nombre.toUpperCase());
  if (dup) return { categoria: { id: dup.id, name: dup.name }, yaExistia: true };
  const creada = await loyversePost(env, "/categories", { name: nombre });
  if (!creada || !creada.id) throw new Error("Loyverse no devolvió la categoría creada");
  return { categoria: { id: creada.id, name: creada.name } };
}

// POST { action:'consumo_interno', payload:{items:[{sku,cantidad,costoManual}],responsable} }
// (portado de Marín 376) → registra varias mermas de una con motivo fijo "consumo_interno"
// (reusa accionMerma, sin duplicar la lógica de descuento de stock/costo).
async function accionConsumoInterno(env, payload) {
  const items = Array.isArray(payload && payload.items) ? payload.items : [];
  if (!items.length) throw new Error("No hay productos para registrar");
  let total = 0, n = 0, avisoStock = "";
  for (const it of items) {
    const r = await accionMerma(env, {
      sku: it.sku, cantidad: it.cantidad, costoManual: it.costoManual,
      motivo: "consumo_interno", origen: "manual", responsable: payload.responsable
    });
    total += r.costoTotal || 0;
    n++;
    if (r.avisoStock) avisoStock = r.avisoStock;
  }
  return { resumen: { n, total, avisoStock } };
}

// POST { action:'merma_lote', payload:{items:[{sku,cantidad,costoManual,origen,lote}],motivo,responsable} }
// (portado de Marín 376) → registra varios productos con el mismo motivo/responsable en una
// sola operación desde la pantalla de Merma (antes solo aceptaba un producto por vez). Mismo
// patrón que accionConsumoInterno (que ya es, en el fondo, este mismo caso con motivo fijo) —
// reusa accionMerma() por producto, sin duplicar su lógica de costo/descuento de stock. Si un
// item falla (SKU inexistente, cantidad inválida), se corta ahí: los anteriores del lote ya
// quedaron guardados con su stock ya descontado (mismo comportamiento ya aceptado en
// accionConsumoInterno, no es nuevo de esta función).
// Mercadería dañada de un proveedor que hace CAMBIO (Ideal, Pan Castaño…): no es una pérdida sino algo por cobrarle al proveedor,
// así que en vez de una merma se crea un lote ya "Retirado" (queda en Pendientes esperando el cambio) y se descuenta el stock,
// igual que retirar un lote desde Vencimientos. La fecha de vencimiento del lote es la de hoy: así aparece en Pendientes.
async function accionDanadoAPendientes(env, payload) {
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", String(payload.sku || "").trim());
  if (!it) throw new Error("SKU no encontrado en el catálogo: " + payload.sku);
  const cantidad = Number(payload.cantidad);
  if (!cantidad || cantidad <= 0) throw new Error("Cantidad inválida para " + it.nombre);
  const unidad = it.sold_by_weight ? "kg" : "un";
  const hoy = fechaDDMMAAAA(), ahora = fechaHoraDDMMAAAA();
  const ins = await run(env,
    `INSERT INTO vencimientos (fecha_ingreso, sku, producto, categoria, unidad, lote, cantidad, fecha_vencimiento, estado, prioridad, accion, fecha_revision, revisado_por, fecha_retiro)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    hoy, it.sku, it.nombre, it.categoria, unidad, "", cantidad, hoy, "Retirado", "⚫",
    String(it.categoria || "").trim().toUpperCase() === "SAN JORGE" ? "Dañado — esperando nota de crédito de San Jorge" : "Dañado — esperando cambio con proveedor", ahora, payload.responsable || "", ahora);
  const out = { filaIndex: ins.meta.last_row_id, sku: it.sku, nombre: it.nombre, categoria: it.categoria, unidad, cantidad,
    costoTotal: 0, aPendientes: true, estado: "Retirado" };
  const res = await sumarStockLoyverse(env, it, -cantidad);
  if (res.ok) {
    out.nuevoStock = res.despues;
    await run(env,
      `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
       VALUES (?,?,?,?,?,?,?,?,?)`,
      ahora, "retiro_gondola", it.sku, it.nombre, it.categoria, it.id_loyverse, res.despues,
      "Dañado (pendiente de cambio): -" + cantidad + " " + unidad + " (" + res.antes + " → " + res.despues + ")", payload.responsable || "");
  } else {
    out.avisoStock = "⚠️ No se pudo descontar el stock en Loyverse (" + res.motivo + "). Revísalo a mano.";
  }
  return out;
}

async function accionMermaLote(env, payload) {
  payload = payload || {};
  const items = Array.isArray(payload.items) ? payload.items : [];
  if (!items.length) throw new Error("No hay productos para registrar");
  if (!MOTIVOS_MERMA_VALIDOS.includes(payload.motivo)) throw new Error("Motivo inválido");
  let total = 0, n = 0, nPend = 0, avisoStock = "";
  const filas = [];
  // Dañado o "cambio con proveedor" de un proveedor que hace cambio: va a Pendientes, no a Mermas.
  const aPendientesPosible = payload.motivo === "dañado" || payload.motivo === "cambio_proveedor";
  const tablaVida = aPendientesPosible ? await getVidaUtilTabla(env) : null;
  for (const it of items) {
    if (aPendientesPosible && it.origen !== "vencimiento") {
      const prod = await get(env, "SELECT categoria FROM productos WHERE sku = ?", String(it.sku || "").trim());
      if (prod && vidaUtilCat(prod.categoria, tablaVida).tipo === "cambio") {
        // Si se indicó de qué lote salen las unidades dañadas, se retiran de ESE lote (parte el lote: lo dañado queda Retirado y el
        // resto sigue abierto); si hay más dañadas que unidades en el lote, el sobrante va como lote aparte. Sin lote, se crea uno nuevo.
        let r;
        const lote = it.loteId ? await get(env, "SELECT * FROM vencimientos WHERE id = ?", Number(it.loteId)) : null;
        if (lote && String(lote.sku) === String(it.sku) && !["Revisado", "Retirado", "Cambiado", "Descuento recibido", "Desechado"].includes(lote.estado)) {
          const k = Number(it.cantidad), enLote = Number(lote.cantidad) || 0, dentro = Math.min(k, enLote);
          const r1 = await accionRevisarLote(env, { filaIndex: lote.id, resultado: "retirado", cantidad: dentro,
            revisadoPor: payload.responsable || "", motivoTexto: "Dañado (pendiente de cambio)" });
          const r2 = k > dentro ? await accionDanadoAPendientes(env, { sku: it.sku, cantidad: k - dentro, responsable: payload.responsable }) : null;
          r = { filaIndex: lote.id, sku: it.sku, nombre: r1.nombre, categoria: r1.categoria, unidad: r1.unidad, cantidad: k, costoTotal: 0,
            aPendientes: true, estado: "Retirado", loteDescontado: lote.id,
            nuevoStock: (r2 && r2.nuevoStock != null) ? r2.nuevoStock : r1.nuevoStock, avisoStock: (r2 && r2.avisoStock) || r1.avisoStock };
        } else {
          r = await accionDanadoAPendientes(env, { sku: it.sku, cantidad: it.cantidad, responsable: payload.responsable });
        }
        n++; nPend++; filas.push(r);
        if (r.avisoStock) avisoStock = r.avisoStock;
        continue;
      }
    }
    // origen/lote son por ítem, no por lote entero: solo el producto agregado desde "Es
    // merma"/"Consumo interno" en Vencimientos trae esos datos, el resto del carrito se guarda
    // como origen manual normal.
    const r = await accionMerma(env, {
      sku: it.sku, cantidad: it.cantidad, costoManual: it.costoManual,
      motivo: payload.motivo, responsable: payload.responsable,
      origen: it.origen === "vencimiento" ? "vencimiento" : "manual",
      lote: it.lote || ""
    });
    total += r.costoTotal || 0;
    n++;
    filas.push(r);
    if (r.avisoStock) avisoStock = r.avisoStock;
  }
  return { resumen: { n, total, avisoStock, aPendientes: nPend }, filas };
}

// POST { action:'marcar_descuento_factura', payload:{filaIndex,montoDescuento,revisadoPor} }
// (portado de Marín 376) → cierra un lote "Retirado" cuando el proveedor lo cambió con
// descuento en la factura (en vez de reponer el producto físico).
async function accionMarcarDescuentoFactura(env, payload) {
  const fi = Number((payload && payload.filaIndex) || 0);
  const row = await get(env, "SELECT * FROM vencimientos WHERE id = ?", fi);
  if (!row) throw new Error("Lote no encontrado");
  if (row.estado !== "Retirado") throw new Error("Este lote no está en estado 'Retirado' — puede que ya se haya cerrado.");
  const monto = payload && payload.montoDescuento != null && payload.montoDescuento !== "" && !isNaN(Number(payload.montoDescuento))
    ? Number(payload.montoDescuento) : null;
  await run(env,
    "UPDATE vencimientos SET estado='Revisado', motivo_cierre='descuento_factura', monto_descuento=?, fecha_revision=?, revisado_por=? WHERE id=?",
    monto, fechaHoraDDMMAAAA(), (payload && payload.revisadoPor) || "", fi);
  return { sku: row.sku, nombre: row.producto, categoria: row.categoria, unidad: row.unidad, lote: row.lote, cantidad: row.cantidad, montoDescuento: monto };
}

// ============================================================
//  ELIMINAR PROVEEDOR — solo permitido si no tiene productos
//  asignados (evita dejar productos huérfanos apuntando a un
//  proveedor que ya no existe en el catálogo).
// ============================================================
// POST { action:'eliminar_proveedor', payload:{id, modo:'reasignar'|'null', nuevo_proveedor_id?} }
// (contrato de Marín Pedidos, Fase 2 — antes Los Cumpas identificaba al proveedor por
// `nombre` y no aceptaba productos asignados; el frontend nuevo siempre manda `id` +
// un modo para decidir qué hacer con los productos que lo tenían). Adaptado al modelo
// dual de Los Cumpas: `productos.proveedor` (TEXT, la fuente "real" que usa el resto
// de la app) y `producto_proveedor_extra` (FK, proveedores adicionales) se actualizan
// los dos — no solo `proveedor_id`, que acá es un campo en paralelo.
async function accionEliminarProveedor(env, payload) {
  payload = payload || {};
  const id = Number(payload.id);
  if (!id) throw new Error("Falta el id del proveedor");
  const prov = await get(env, "SELECT id, nombre FROM proveedores WHERE id = ?", id);
  if (!prov) throw new Error("Ese proveedor no existe");
  if (prov.nombre === "SIN PROVEEDOR") throw new Error("SIN PROVEEDOR no es un proveedor real, no se puede eliminar");

  const conteo = await get(env,
    `SELECT COUNT(DISTINCT sku) AS n FROM (
       SELECT sku FROM productos WHERE proveedor = ? OR proveedor_id = ?
       UNION ALL
       SELECT sku FROM producto_proveedor_extra WHERE proveedor_id = ?
     )`, prov.nombre, id, id);
  const productosAfectados = (conteo && conteo.n) || 0;

  // Si hay productos asignados y todavía no llegó un `modo` explícito, se corta acá
  // y se le pregunta al usuario qué hacer con ellos (reasignar a otro proveedor, o
  // dejarlos sin proveedor) — sin esto, el primer llamado del frontend (que manda
  // solo `id`, sin `modo`, para mostrar el diálogo) borraría el proveedor de esos
  // productos sin que el usuario llegara a elegir nada.
  if (productosAfectados > 0 && payload.modo !== "reasignar" && payload.modo !== "null") {
    return { requiereModo: true, productosAfectados };
  }

  if (productosAfectados > 0) {
    const modo = payload.modo === "reasignar" ? "reasignar" : "null";
    if (modo === "reasignar") {
      const nuevoId = Number(payload.nuevo_proveedor_id);
      if (!nuevoId) throw new Error("Falta el proveedor de reemplazo");
      const nuevo = await get(env, "SELECT id, nombre FROM proveedores WHERE id = ?", nuevoId);
      if (!nuevo) throw new Error("El proveedor de reemplazo no existe");
      await run(env, "UPDATE productos SET proveedor = ?, proveedor_id = ? WHERE proveedor = ? OR proveedor_id = ?",
        nuevo.nombre, nuevo.id, prov.nombre, id);
      // OR IGNORE: si un sku ya tenía al proveedor nuevo como extra, evita chocar con
      // la PK (sku, proveedor_id) — esa fila sobrante se limpia con el DELETE de abajo.
      await run(env, "UPDATE OR IGNORE producto_proveedor_extra SET proveedor_id = ? WHERE proveedor_id = ?", nuevo.id, id);
    } else {
      await run(env, "UPDATE productos SET proveedor = NULL, proveedor_id = NULL WHERE proveedor = ? OR proveedor_id = ?", prov.nombre, id);
    }
  }
  // Limpia lo que haya quedado de `producto_proveedor_extra` apuntando al proveedor
  // eliminado (rows movidas con éxito arriba, o directamente en modo "null") — sin
  // esto, el DELETE de `proveedores` de abajo dejaría referencias huérfanas.
  await run(env, "DELETE FROM producto_proveedor_extra WHERE proveedor_id = ?", id);
  await run(env, "DELETE FROM proveedores WHERE id = ?", id);
  return { id, nombre: prov.nombre, productosAfectados };
}

async function accionCrearSector(env, payload) {
  const nombre = String((payload || {}).nombre || "").trim().toUpperCase();
  if (!nombre) throw new Error("Falta el nombre del sector");
  await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", nombre);
  // El frontend (psCrearSectorInline) lee j.sector como el nombre del sector (string, no
  // objeto) — antes esto devolvía {nombre} plano, sin la clave "sector", mismo bug que
  // accionCrearProveedor.
  return { sector: nombre };
}

// ============================================================
//  ACTIVAR SEGUIMIENTO DE INVENTARIO
//  Algunos productos en Loyverse se crearon sin "track_stock" —
//  sin esto activado, Loyverse no permite sumar/restar stock.
//  Se activa reenviando el ítem completo con track_stock=true.
// ============================================================
async function accionHabilitarTrackStock(env, payload) {
  const sku = String((payload && payload.sku) || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);
  if (it.track_stock) return { ok: true, yaEstaba: true };
  if (!it.id_loyverse) throw new Error("Falta el id de Loyverse (vuelve a sincronizar el catálogo)");

  const item = await loyverseGet(env, "/items/" + it.id_loyverse, {});
  await loyversePost(env, "/items", Object.assign({}, item, { track_stock: true }));
  await run(env, "UPDATE productos SET track_stock = 1, stock = COALESCE(stock, 0) WHERE sku = ?", sku);
  return { ok: true, yaEstaba: false };
}


// ============================================================
//  ACTIVAR IVA
//  Algunos productos quedaron creados en Loyverse SIN el impuesto
//  IVA asignado (ej. porque al crearlos no se pudo detectar el
//  impuesto todavía). Sin esto, Loyverse vende el producto sin
//  cobrar IVA. Se activa reenviando el ítem completo con el
//  impuesto IVA agregado a su lista de taxes (sin tocar otros
//  impuestos que ya pudiera tener).
// ============================================================
async function accionActivarIva(env, payload) {
  const sku = String((payload && payload.sku) || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);
  if (it.con_iva) return { ok: true, yaEstaba: true };
  if (!it.id_loyverse) throw new Error("Falta el id de Loyverse (vuelve a sincronizar el catálogo)");

  const ivaTaxId = await obtenerIvaTaxId(env);
  const item = await loyverseGet(env, "/items/" + it.id_loyverse, {});
  const taxIdsActuales = Array.isArray(item.tax_ids) ? item.tax_ids : [];
  const yaTieneEseImpuesto = taxIdsActuales.includes(ivaTaxId);
  const nuevosTaxIds = yaTieneEseImpuesto ? taxIdsActuales : [...taxIdsActuales, ivaTaxId];

  const actualizado = await loyversePost(env, "/items", Object.assign({}, item, { tax_ids: nuevosTaxIds }));

  // Verificación real contra lo que Loyverse devolvió — antes esto se daba por hecho
  // sin comprobar, así que el botón podía marcarse "activado" sin que el impuesto
  // realmente hubiera quedado asignado en Loyverse.
  const confirmado = Array.isArray(actualizado.tax_ids) && actualizado.tax_ids.includes(ivaTaxId);
  if (!confirmado) throw new Error("Loyverse no confirmó el impuesto asignado (revisa el impuesto IVA en el Back Office)");

  await run(env, "UPDATE productos SET con_iva = 1 WHERE sku = ?", sku);
  return { ok: true, yaEstaba: false };
}


//  Confirmado contra la documentación/comportamiento real de la
//  API de Loyverse: POST /items sin "id" crea un ítem nuevo (no
//  existe un endpoint separado "crear producto" — es el mismo
//  POST que se usa para actualizar, la diferencia es no mandar id).
//  El SKU se asigna automáticamente (numérico correlativo de 5
//  dígitos) para que el usuario no tenga que inventar uno.
// ============================================================
// ============================================================
//  DUPLICADOS POR CÓDIGO DE BARRAS
//  Devuelve todos los productos que comparten el mismo barcode —
//  puede pasar si se creó el mismo producto más de una vez, en
//  Loyverse directo o desde la app antes de tener este chequeo.
// ============================================================
async function buscarPorBarcode(env, barcode) {
  barcode = String(barcode || "").trim();
  if (!barcode) return [];
  const { results } = await env.DB.prepare(
    "SELECT sku, nombre, categoria, proveedor, sector, barcode, precio, costo, stock, sold_by_weight, track_stock, con_iva FROM productos WHERE barcode = ?"
  ).bind(barcode).all();
  return results;
}

// ============================================================
//  FICHA COMPLETA DE UN PRODUCTO (para editar todo, tipo Loyverse)
// ============================================================
async function fichaProducto(env, sku) {
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);
  const { results: extras } = await env.DB.prepare(
    "SELECT pv.id, pv.nombre FROM producto_proveedor_extra pe JOIN proveedores pv ON pv.id = pe.proveedor_id WHERE pe.sku = ? ORDER BY pv.nombre"
  ).bind(sku).all();
  it.proveedoresExtra = extras;
  return it;
}

// Resumen de ventas de UN sku (u7/u14/u30/u90/rev/prof) — misma ventana de fechas
// que ventasResumenTodas(), pero acotado a un solo producto.
async function ventaResumenUnSku(env, sku) {
  const ahora = Date.now();
  const d7 = fechaISO(new Date(ahora - 7 * 86400000));
  const d14 = fechaISO(new Date(ahora - 14 * 86400000));
  const d30 = fechaISO(new Date(ahora - 30 * 86400000));
  const d90 = fechaISO(new Date(ahora - 90 * 86400000));
  return get(env,
    `SELECT sku,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u7,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u14,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u30,
       SUM(CASE WHEN fecha_venta >= ? THEN cantidad ELSE 0 END) AS u90,
       SUM(venta) AS rev, SUM(utilidad) AS prof
     FROM ventas WHERE sku = ? GROUP BY sku`,
    d7, d14, d30, d90, sku);
}

// ============================================================
//  FICHA COMPLETA DE PRODUCTO (portado de Marín 376, ver repFichaProducto) —
//  producto + ventas + lotes activos + mermas recientes + movimientos de
//  auditoría + historial de precios + proveedor (principal y extras). El
//  ?action=ficha_producto de Argomedo devolvía solo el producto plano
//  (ver fichaProducto arriba, que se conserva para no romper nada existente);
//  esta versión es la que consume el frontend de Marín.
// ============================================================
async function repFichaProducto(env, sku) {
  const producto = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!producto) throw new Error("SKU no encontrado en el catálogo: " + sku);
  const venta = await ventaResumenUnSku(env, sku);

  const { results: lotes } = await env.DB.prepare("SELECT * FROM vencimientos WHERE sku = ? ORDER BY fecha_vencimiento ASC").bind(sku).all();
  const ordenPrio = { "⚫": 0, "🔴": 1, "🟠": 2, "🟡": 3, "🟢": 4, "—": 5 };
  const lotesActivos = lotes.filter(l => l.estado !== "Revisado")
    .sort((a, b) => (ordenPrio[a.prioridad] ?? 9) - (ordenPrio[b.prioridad] ?? 9));

  const { results: mermas } = await env.DB.prepare("SELECT * FROM mermas WHERE sku = ? ORDER BY id DESC LIMIT 20").bind(sku).all();
  const { results: auditoria } = await env.DB.prepare("SELECT * FROM auditoria WHERE sku = ? ORDER BY id DESC LIMIT 30").bind(sku).all();
  const { results: historialPrecios } = await env.DB.prepare("SELECT * FROM historial_precios WHERE sku = ? ORDER BY id DESC LIMIT 20").bind(sku).all();
  // Ventas diarias recientes (portado de Marín 376, Fase 2) — Marín las lee de su
  // propia tabla `ventas_diarias`; Los Cumpas agrupa directo sobre `ventas` (permanente,
  // nunca purgada), que ya cumple el mismo rol. 21 días = 3 semanas, de sobra para el
  // historial de movimientos de la ficha.
  const { results: ventasDiarias } = await env.DB.prepare(
    "SELECT fecha_venta AS fecha, SUM(cantidad) AS unidades, SUM(venta) AS venta, SUM(utilidad) AS utilidad " +
    "FROM ventas WHERE sku = ? GROUP BY fecha_venta ORDER BY fecha_venta DESC LIMIT 21"
  ).bind(sku).all();

  const fechasCandidatas = [];
  if (auditoria[0]) fechasCandidatas.push(auditoria[0].fecha);
  if (mermas[0]) fechasCandidatas.push(mermas[0].fecha);
  if (lotes[0]) fechasCandidatas.push(lotes[0].fecha_ingreso);
  const ultimaModificacion = fechasCandidatas.sort((a, b) => {
    const da = parseFechaDDMMAAAA((a || "").slice(0, 10)), db = parseFechaDDMMAAAA((b || "").slice(0, 10));
    return (db ? db.getTime() : 0) - (da ? da.getTime() : 0);
  })[0] || null;

  const proveedor = producto.proveedor_id ? await get(env, "SELECT id, nombre FROM proveedores WHERE id = ?", producto.proveedor_id) : null;
  const { results: proveedoresExtraRows } = await env.DB.prepare(
    "SELECT pv.id, pv.nombre FROM producto_proveedor_extra pe JOIN proveedores pv ON pv.id = pe.proveedor_id WHERE pe.sku = ? ORDER BY pv.nombre"
  ).bind(sku).all();

  return {
    producto: {
      sku: producto.sku, nombre: producto.nombre, categoria: producto.categoria,
      barcode: producto.barcode, costo: producto.costo, precio: producto.precio,
      margen: producto.precio > 0 ? Math.round((1 - producto.costo / producto.precio) * 100) : null,
      stock: producto.stock, trackStock: !!producto.track_stock, soldByWeight: !!producto.sold_by_weight,
      descripcion: producto.descripcion || "", idLoyverse: producto.id_loyverse || "",
      imagen: producto.imagen_url || "",
      proveedorId: producto.proveedor_id || null, proveedor: proveedor ? proveedor.nombre : (producto.proveedor || null),
      sector: producto.sector || null,
      proveedoresExtra: proveedoresExtraRows.map(r => r.nombre),
      proveedoresIdsExtra: proveedoresExtraRows.map(r => ({ id: r.id, nombre: r.nombre })),
      ultimaModificacion
    },
    ventas: venta ? { u7: venta.u7 || 0, u14: venta.u14 || 0, u30: venta.u30 || 0, u90: venta.u90 || 0, rev: Math.round(venta.rev || 0), prof: Math.round(venta.prof || 0) } : null,
    lotes: lotesActivos.map(l => ({
      filaIndex: l.id, lote: l.lote, cantidad: l.cantidad, fechaVencimiento: l.fecha_vencimiento,
      estado: l.estado, prioridad: l.prioridad, accion: l.accion, precioRecomendado: l.precio_recomendado
    })),
    // Últimos lotes ya cerrados (Revisado): los cierra el sistema cuando el producto queda sin stock, o una persona al revisarlos.
    // La Ficha los muestra aparte para dejar rastro (p. ej. un intento de recepción que falló en Loyverse).
    lotesCerrados: lotes.filter(l => l.estado === "Revisado").sort((a, b) => b.id - a.id).slice(0, 10).map(l => ({
      filaIndex: l.id, lote: l.lote, cantidad: l.cantidad, fechaVencimiento: l.fecha_vencimiento, fechaIngreso: l.fecha_ingreso,
      estado: l.estado, accion: l.accion, motivoCierre: l.motivo_cierre, fechaRevision: l.fecha_revision, revisadoPor: l.revisado_por
    })),
    mermasRecientes: mermas.map(m => ({ fecha: m.fecha, cantidad: m.cantidad, motivo: m.motivo, costoTotal: m.costo_total, responsable: m.responsable })),
    movimientos: auditoria.map(a => ({ id: a.id, fecha: a.fecha, accion: a.accion, stock: a.stock, cantidad: a.cantidad, motivo: a.motivo, responsable: a.responsable, esCambio: a.cambio_cierra != null })),
    ventasDiarias: ventasDiarias.map(v => ({ fecha: v.fecha, unidades: v.unidades, venta: v.venta, utilidad: v.utilidad })),
    historialPrecios: historialPrecios.map(h => ({
      fecha: h.fecha, precioAntes: h.precio_antes, precioDespues: h.precio_despues,
      costoAntes: h.costo_antes, costoDespues: h.costo_despues, responsable: h.responsable
    }))
  };
}

// ============================================================
//  EDITAR PRODUCTO (ficha completa) — reenvía el ítem completo a
//  Loyverse con los campos que vinieron en el payload, igual que
//  actualizarPrecioCostoLoyverse pero para todos los campos editables
//  de golpe (nombre, barcode, precio, costo, categoría no se toca
//  porque Loyverse la controla por category_id, no por texto).
// ============================================================
async function accionEditarProducto(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);
  if (!it.id_loyverse || !it.variant_id) throw new Error("Falta id de Loyverse (vuelve a sincronizar el catálogo)");

  const nuevoBarcode = payload.barcode != null ? String(payload.barcode).trim() : it.barcode;
  if (nuevoBarcode && nuevoBarcode !== it.barcode) {
    const dup = await get(env, "SELECT sku FROM productos WHERE barcode = ? AND sku != ?", nuevoBarcode, sku);
    if (dup) throw new Error("Ese código de barras ya lo usa el SKU " + dup.sku);
  }

  const item = await loyverseGet(env, "/items/" + it.id_loyverse, {});
  const nombre = payload.nombre != null ? String(payload.nombre).trim() : it.nombre;
  const precio = payload.precio != null && payload.precio !== "" ? Number(payload.precio) : it.precio;
  const costo = payload.costo != null && payload.costo !== "" ? Number(payload.costo) : it.costo;
  const soldByWeight = payload.soldByWeight != null ? !!payload.soldByWeight : !!it.sold_by_weight;
  const { storeId } = await obtenerStoreId(env);

  // Categoría de Loyverse — FIX: el frontend (Ficha de producto, combo "Categoría de
  // Loyverse") manda payload.categoria hace rato, pero esta función nunca la leía: se
  // guardaba en el estado del combo y nada más, category_id nunca se tocaba en Loyverse
  // ni se actualizaba productos.categoria en D1 (el usuario reportó exactamente esto:
  // "asigné la categoría por la webapp pero Loyverse no la asocia"). El <select> manda el
  // NOMBRE (no el id, ver comentario en index.html junto al combo), así que acá se
  // resuelve a su id real contra Loyverse — mismo patrón ya usado en accionCrearCategoria
  // (busca por nombre, la crea si no existe) — antes de reenviar el ítem.
  const categoriaNombre = payload.categoria != null ? String(payload.categoria).trim() : it.categoria;
  let categoryId = null;
  if (categoriaNombre && categoriaNombre !== it.categoria) {
    try {
      const categorias = await loyverseGetAll(env, "/categories", "categories");
      const match = categorias.find(c => String(c.name || "").trim().toUpperCase() === categoriaNombre.toUpperCase());
      if (match) {
        categoryId = match.id;
      } else {
        const creada = await loyversePost(env, "/categories", { name: categoriaNombre });
        if (creada && creada.id) categoryId = creada.id;
      }
    } catch (e) {
      // No bloquea el resto del guardado — el nombre igual queda actualizado en D1 más
      // abajo, solo no se pudo sincronizar el category_id real con Loyverse esta vez.
    }
  }

  // Deja registro en historial_precios ANTES de escribir en Loyverse (igual que Marín
  // 376) — es la fuente que después lee Ficha de producto y el futuro proyecto
  // financiero para reconstruir la evolución de costo/precio.
  if (precio !== it.precio || costo !== it.costo) {
    await run(env,
      `INSERT INTO historial_precios (sku, fecha, precio_antes, precio_despues, costo_antes, costo_despues, responsable)
       VALUES (?,?,?,?,?,?,?)`,
      sku, fechaHoraDDMMAAAA(), it.precio, precio, it.costo, costo, payload.responsable || "");
  }

  const variantes = (item.variants || []).map(v => {
    if (v.variant_id !== it.variant_id) return v;
    const copia = Object.assign({}, v, { barcode: nuevoBarcode, cost: costo });
    // Igual que en actualizarPrecioCostoLoyverse: Loyverse rechaza default_price si
    // default_pricing_type sigue en "VARIABLE" — al editar desde la ficha se asume
    // que el usuario quiere un precio fijo, así que se ajusta el tipo junto al valor.
    copia.default_pricing_type = "FIXED";
    copia.default_price = precio;
    const stores = (v.stores || []).map(s =>
      s.store_id === storeId ? Object.assign({}, s, { price: precio, pricing_type: "FIXED" }) : s
    );
    if (!stores.some(s => s.store_id === storeId)) {
      stores.push({ store_id: storeId, price: precio, pricing_type: "FIXED", available_for_sale: true });
    }
    copia.stores = stores;
    return copia;
  });
  const itemPost = Object.assign({}, item, { item_name: nombre, sold_by_weight: soldByWeight, variants: variantes });
  if (categoryId) itemPost.category_id = categoryId;
  await loyversePost(env, "/items", itemPost);

  // Ficha (fp-pv-prov, pestaña "Proveedores") manda proveedor_id — el select real de
  // proveedores de la WebApp, no texto libre. FIX: esto leía payload.proveedor (un
  // string que ningún caller manda desde hace tiempo), así que cambiar el "Proveedor
  // principal" desde la Ficha nunca se guardaba en el servidor — solo parecía andar
  // porque el frontend actualizaba su copia local antes de avisar "Producto
  // actualizado". Se acepta proveedor_id (resuelto a nombre) y, de respaldo,
  // payload.proveedor como string por si algún otro caller lo sigue mandando así.
  let proveedor = it.proveedor;
  let proveedorId = it.proveedor_id || null;
  if (payload.proveedor_id !== undefined) {
    const proveedorIdStr = String(payload.proveedor_id || "").trim();
    if (!proveedorIdStr) {
      proveedor = null; proveedorId = null; // "Sin proveedor" — limpia los dos campos
    } else {
      const pid = Number(proveedorIdStr);
      const provRow = pid ? await get(env, "SELECT nombre FROM proveedores WHERE id = ?", pid) : null;
      if (provRow) { proveedor = provRow.nombre; proveedorId = pid; }
    }
  } else if (payload.proveedor != null) {
    proveedor = String(payload.proveedor).trim();
  }
  const sector = payload.sector != null ? String(payload.sector).trim() : it.sector;
  await run(env,
    "UPDATE productos SET nombre=?, barcode=?, precio=?, costo=?, sold_by_weight=?, proveedor=?, proveedor_id=?, sector=?, categoria=? WHERE sku=?",
    nombre, nuevoBarcode, precio, costo, soldByWeight ? 1 : 0, proveedor || null, proveedorId, sector || null, categoriaNombre || it.categoria, sku);
  if (proveedor) await run(env, "INSERT OR IGNORE INTO proveedores (nombre) VALUES (?)", proveedor);
  if (sector) await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", sector);

  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "editar_producto", sku, nombre, categoriaNombre || it.categoria, it.id_loyverse, it.stock, "Ficha editada desde la app", payload.responsable || "");

  return { sku, nombre, precio, costo, barcode: nuevoBarcode, proveedor, sector, categoria: categoriaNombre || it.categoria, peso: soldByWeight };
}

// ============================================================
//  EDITAR PRECIO — versión liviana de accionEditarProducto, usada por "Lista de precios"
//  (edición rápida inline, una fila por producto). Solo toca precio — no nombre/barcode/costo/
//  proveedor/sector. Deja historial_precios ANTES de escribir en Loyverse (mismo criterio ya
//  usado en accionEditarProducto/accionLoteNuevo).
// ============================================================
async function accionEditarPrecio(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);
  if (!it.id_loyverse || !it.variant_id) throw new Error("Falta id de Loyverse (vuelve a sincronizar el catálogo)");

  // Precio y costo son independientes entre sí — payload puede traer solo uno de los dos
  // (ej. Recepción "Guardar cambios" con cantidad 0 cuando cambió el costo de esta compra
  // pero el precio de venta se deja igual a propósito, o el módulo "Sin costo" que solo
  // manda costo). ANTES esto exigía payload.precio siempre, así que un costo-only fallaba
  // con "Precio inválido" sin llegar siquiera a guardar el costo — reportado: Recepción
  // tiraba ese error al guardar un cambio de costo con el precio vigente sin tocar.
  const precioNuevo = payload.precio != null && payload.precio !== "" ? Number(payload.precio) : null;
  const costoNuevo = payload.costo != null && payload.costo !== "" ? Number(payload.costo) : null;
  if (precioNuevo != null && (isNaN(precioNuevo) || precioNuevo < 0)) throw new Error("Precio inválido");
  if (costoNuevo != null && (isNaN(costoNuevo) || costoNuevo < 0)) throw new Error("Costo inválido");
  if (precioNuevo == null && costoNuevo == null) throw new Error("Indica un precio o costo nuevo");

  const precioCambia = precioNuevo != null && precioNuevo !== it.precio;
  const costoCambia = costoNuevo != null && costoNuevo !== it.costo;
  if (!precioCambia && !costoCambia) {
    return { sku, nombre: it.nombre, ok: true, precio: it.precio, costo: it.costo, sinCambios: true };
  }

  await run(env,
    `INSERT INTO historial_precios (sku, fecha, precio_antes, precio_despues, costo_antes, costo_despues, responsable)
     VALUES (?,?,?,?,?,?,?)`,
    sku, fechaHoraDDMMAAAA(), it.precio, precioNuevo != null ? precioNuevo : it.precio,
    it.costo, costoNuevo != null ? costoNuevo : it.costo, payload.responsable || "");

  await actualizarPrecioCostoLoyverse(env, it.id_loyverse, it.variant_id, precioNuevo, costoNuevo);
  const sets = [], vals = [];
  if (precioNuevo != null) { sets.push("precio = ?"); vals.push(precioNuevo); }
  if (costoNuevo != null) { sets.push("costo = ?"); vals.push(costoNuevo); }
  vals.push(sku);
  await run(env, "UPDATE productos SET " + sets.join(", ") + " WHERE sku = ?", ...vals);

  const precioFinal = precioNuevo != null ? precioNuevo : it.precio;
  const costoFinal = costoNuevo != null ? costoNuevo : it.costo;
  const advertencia = (costoFinal != null && Number(costoFinal) > precioFinal)
    ? "⚠️ El costo queda por encima del precio de venta — revisa si es intencional (venta a pérdida)."
    : "";

  const detalle = [];
  if (precioCambia) detalle.push("Precio: $" + it.precio + " → $" + precioNuevo);
  if (costoCambia) detalle.push("Costo: $" + it.costo + " → $" + costoNuevo);
  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "editar_precio", sku, it.nombre, it.categoria, it.id_loyverse, it.stock,
    detalle.join(" · "), payload.responsable || "");

  return { sku, nombre: it.nombre, ok: true, precio: precioFinal, costo: costoFinal, advertencia };
}

// Redondeo comercial "terminación 50/90": dentro de cada centena, un precio con resto
// (precio mod 100) entre 1 y 50 sube al _50 de esa misma centena, y entre 51 y 99 sube al
// _90 (ej: 744→750, 767→790, 760→790). Los que ya terminan en 00/50/90 no se tocan — se
// asume que esos ya son precios "limpios" puestos a propósito. Pedido explícito del dueño
// tras revisar el catálogo completo (2026-09-26): solo ~29 de 3211 productos con precio
// "raro" calzaban con esta regla.
function redondeoComercial5090(precio) {
  const entero = Math.round(Number(precio));
  const resto = ((entero % 100) + 100) % 100;
  if (resto === 0 || resto === 50 || resto === 90) return entero;
  const base = entero - resto;
  if (resto <= 50) return base + 50;
  if (resto <= 90) return base + 90;
  return base + 150;
}

// GET /?action=redondear_precios_comercial[&dry=1]  →  aplica redondeoComercial5090 a
// TODOS los productos con precio (excluye los sin precio), reusando accionEditarPrecio por
// SKU para que cada cambio quede igual de trazado que uno manual (Loyverse + D1 +
// historial_precios + auditoria). Con &dry=1 solo devuelve la vista previa sin aplicar
// nada — pensado para volver a correrlo sin riesgo si el catálogo cambia con el tiempo.
async function accionRedondearPreciosComercial(env, dryRun) {
  const { results: productos } = await env.DB.prepare(
    "SELECT sku, nombre, precio FROM productos WHERE precio IS NOT NULL AND precio > 0"
  ).all();
  const cambios = [];
  for (const p of productos) {
    const nuevo = redondeoComercial5090(p.precio);
    if (nuevo !== Math.round(Number(p.precio))) cambios.push({ sku: p.sku, nombre: p.nombre, precioAntes: p.precio, precioDespues: nuevo });
  }
  if (dryRun) return { dryRun: true, total: productos.length, aCambiar: cambios.length, cambios };
  const aplicados = [];
  const errores = [];
  for (const c of cambios) {
    try {
      const r = await accionEditarPrecio(env, { sku: c.sku, precio: c.precioDespues, responsable: "Redondeo comercial 50/90" });
      aplicados.push(r);
    } catch (e) {
      errores.push({ sku: c.sku, nombre: c.nombre, error: String((e && e.message) || e) });
    }
  }
  return { dryRun: false, total: productos.length, aCambiar: cambios.length, aplicados: aplicados.length, errores };
}

// ============================================================
//  ELIMINAR PRODUCTO — borrado real en Loyverse (irreversible).
//  Se pide confirmación en el frontend antes de llamar esto.
// ============================================================
async function accionEliminarProducto(env, payload) {
  const sku = String((payload || {}).sku || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  const it = await get(env, "SELECT * FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);

  if (it.id_loyverse) {
    let res;
    try {
      res = await fetch(LOYVERSE_API + "/items/" + it.id_loyverse, {
        method: "DELETE",
        headers: { "Authorization": "Bearer " + env.LOYVERSE_API_TOKEN },
        signal: AbortSignal.timeout(20000)
      });
    } catch (fetchErr) {
      throw new Error(fetchErr.name === "TimeoutError" || fetchErr.name === "AbortError"
        ? "Loyverse no respondió a tiempo (20s) — vuelve a intentar"
        : "No se pudo contactar a Loyverse: " + fetchErr.message);
    }
    // 404 = ya no existe en Loyverse (igual se limpia de D1 abajo); cualquier otro
    // error sí se reporta, porque puede ser una falla real que conviene saber.
    if (!res.ok && res.status !== 404) {
      throw new Error("Loyverse HTTP " + res.status + ": " + (await res.text()).slice(0, 200));
    }
  }

  await run(env, "DELETE FROM productos WHERE sku = ?", sku);
  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "eliminar_producto", sku, it.nombre, it.categoria, it.id_loyverse, it.stock, "Eliminado desde la app", (payload || {}).responsable || "");

  return { sku, nombre: it.nombre };
}

// ============================================================
//  MÓDULO PROVEEDORES — listado con conteo, y productos de uno.
//  Un producto puede tener un proveedor PRINCIPAL (productos.proveedor)
//  y proveedores EXTRA (producto_proveedor_extra) — el conteo y el
//  listado consideran ambos, sin contar dos veces el mismo SKU si
//  por error apareciera en los dos a la vez.
// ============================================================
async function listaProveedoresConConteo(env) {
  // LEFT JOIN desde la tabla `proveedores` (catálogo de nombres) hacia `productos`
  // (principal) y `producto_proveedor_extra` (adicionales), combinados con UNION
  // y contados con DISTINCT sku — así aparecen también los proveedores creados
  // pero sin ningún producto asignado todavía (total=0).
  const { results } = await env.DB.prepare(
    `SELECT proveedor, COUNT(DISTINCT sku) as total FROM (
       SELECT pr.nombre as proveedor, p.sku as sku FROM proveedores pr LEFT JOIN productos p ON p.proveedor = pr.nombre
       UNION
       SELECT pr.nombre as proveedor, pe.sku as sku FROM proveedores pr JOIN producto_proveedor_extra pe ON pe.proveedor_id = pr.id
       UNION ALL
       SELECT 'SIN PROVEEDOR' as proveedor, sku FROM productos WHERE proveedor IS NULL OR proveedor = ''
     )
     GROUP BY proveedor
     ORDER BY CASE WHEN proveedor='SIN PROVEEDOR' THEN 1 ELSE 0 END, proveedor COLLATE NOCASE`
  ).all();
  // El LEFT JOIN sin match deja sku=NULL — se filtra ese caso de la cuenta pero se
  // conserva el proveedor en la lista (total=0), igual que antes.
  return results.map(r => ({ proveedor: r.proveedor, total: r.total }));
}

async function productosDeProveedor(env, proveedor) {
  proveedor = String(proveedor || "").trim();
  const esSinProveedor = !proveedor || proveedor === "SIN PROVEEDOR";
  if (esSinProveedor) {
    const { results } = await env.DB.prepare(
      "SELECT sku, nombre, barcode, precio, costo, stock, sold_by_weight, track_stock FROM productos WHERE proveedor IS NULL OR proveedor = '' ORDER BY nombre"
    ).all();
    return results;
  }
  const { results } = await env.DB.prepare(
    `SELECT DISTINCT p.sku, p.nombre, p.barcode, p.precio, p.costo, p.stock, p.sold_by_weight, p.track_stock
     FROM productos p
     LEFT JOIN producto_proveedor_extra pe ON pe.sku = p.sku
     LEFT JOIN proveedores pv ON pv.id = pe.proveedor_id
     WHERE p.proveedor = ? OR pv.nombre = ?
     ORDER BY p.nombre`
  ).bind(proveedor, proveedor).all();
  return results;
}

// POST { action:'agregar_proveedor_extra', payload:{sku,proveedor} } — asigna un
// proveedor ADICIONAL a un producto (además de su proveedor principal). Crea el
// proveedor en el catálogo si no existía todavía, igual que el proveedor principal.
async function accionAgregarProveedorExtra(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  const nombre = String(payload.proveedor || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  if (!nombre) throw new Error("Falta el nombre del proveedor");
  const it = await get(env, "SELECT sku FROM productos WHERE sku = ?", sku);
  if (!it) throw new Error("Producto no encontrado: " + sku);

  await run(env, "INSERT OR IGNORE INTO proveedores (nombre) VALUES (?)", nombre);
  const prov = await get(env, "SELECT id FROM proveedores WHERE nombre = ?", nombre);
  await run(env, "INSERT OR IGNORE INTO producto_proveedor_extra (sku, proveedor_id) VALUES (?, ?)", sku, prov.id);
  return { sku, proveedor: nombre };
}

// POST { action:'quitar_proveedor_extra', payload:{sku,proveedor} } — quita un
// proveedor adicional de un producto (no toca el proveedor principal).
async function accionQuitarProveedorExtra(env, payload) {
  payload = payload || {};
  const sku = String(payload.sku || "").trim();
  const nombre = String(payload.proveedor || "").trim();
  if (!sku) throw new Error("Falta el SKU");
  if (!nombre) throw new Error("Falta el nombre del proveedor");
  const prov = await get(env, "SELECT id FROM proveedores WHERE nombre = ?", nombre);
  if (!prov) return { sku, proveedor: nombre }; // no existía, nada que quitar
  await run(env, "DELETE FROM producto_proveedor_extra WHERE sku = ? AND proveedor_id = ?", sku, prov.id);
  return { sku, proveedor: nombre };
}

async function accionCrearProducto(env, payload) {
  payload = payload || {};
  const nombre = String(payload.nombre || "").trim();
  if (!nombre) throw new Error("Falta el nombre del producto");

  // Nombre duplicado (sin importar mayúsculas/espacios extra) — sin esto, reintentar crear
  // el mismo producto por un error de conexión aparente (ver el fix de accionCrearProducto
  // devolviendo la respuesta sin envolver en "producto") generaba varios SKUs distintos del
  // mismo producto, sin ningún aviso.
  // permitirNombreRepetido: el usuario confirmó que es OTRO producto con el mismo nombre (la app
  // se lo pregunta). Solo salta este control: el de código de barras repetido sigue activo.
  if (!payload.forzarDuplicado && !payload.permitirNombreRepetido) {
    const dupNombre = await get(env, "SELECT sku FROM productos WHERE UPPER(TRIM(nombre)) = UPPER(?)", nombre);
    if (dupNombre) throw new Error("DUPLICADO: Ya existe un producto con ese nombre (SKU " + dupNombre.sku + ")");
  }

  const barcode = String(payload.barcode || "").trim();
  if (barcode && !payload.forzarDuplicado) {
    const dup = await get(env, "SELECT sku, nombre FROM productos WHERE barcode = ?", barcode);
    if (dup) throw new Error("DUPLICADO: Ese código de barras ya está en uso por '" + dup.nombre + "' (SKU " + dup.sku + ")");
  }

  // Siguiente SKU numérico de 5 dígitos disponible, siguiendo la secuencia ya usada
  // en el catálogo — solo mira SKUs que YA son de exactamente 5 dígitos, para no
  // dispararse a un número absurdo si algún producto viejo usa el barcode como SKU.
  const maxRow = await get(env,
    "SELECT MAX(CAST(sku AS INTEGER)) as maxsku FROM productos WHERE LENGTH(sku) = 5 AND sku GLOB '[0-9][0-9][0-9][0-9][0-9]'");
  let candidato = (maxRow && maxRow.maxsku ? maxRow.maxsku : 9999) + 1;
  while (await get(env, "SELECT 1 FROM productos WHERE sku = ?", String(candidato))) candidato++;
  let sku = String(candidato);

  const precio = payload.precio != null && payload.precio !== "" ? Number(payload.precio) : 0;
  // El frontend (cp-guardar) manda el costo como "coste" (mismo nombre que usa Marín) — antes
  // acá se leía "costo" (sin la e), que el frontend nunca manda, así que el costo quedaba
  // SIEMPRE en 0 al crear un producto nuevo sin importar lo que se escribiera en el campo.
  const costoRaw = payload.coste != null && payload.coste !== "" ? payload.coste : payload.costo;
  const costo = costoRaw != null && costoRaw !== "" ? Number(costoRaw) : 0;
  const trackStock = payload.trackStock !== false; // por defecto SÍ sigue inventario
  const soldByWeight = !!payload.soldByWeight;
  const activo = true; // todo producto creado queda disponible para la venta en el POS (siempre)
  const quiereIva = payload.activarIva !== false; // por defecto SÍ intenta activar IVA (desmarcable para productos exentos)
  const stockMinimo = (payload.stockMinimo != null && payload.stockMinimo !== "") ? Number(payload.stockMinimo) : null;
  // El formulario de Crear producto manda proveedor_id (select de "Gestionar
  // proveedores" — el combo real de la WebApp, no texto libre); se resuelve a nombre
  // acá porque `productos.proveedor` (TEXT) sigue siendo la fuente que de verdad usa
  // el resto de la app. Se acepta también `proveedor` como string por si algún otro
  // caller todavía lo manda así.
  let proveedor = String(payload.proveedor || "").trim();
  const proveedorId = Number(payload.proveedor_id) || null;
  if (!proveedor && proveedorId) {
    const provRow = await get(env, "SELECT nombre FROM proveedores WHERE id = ?", proveedorId);
    if (provRow) proveedor = provRow.nombre;
  }
  const sector = String(payload.sector || "").trim();

  // Categoría de Loyverse: opcional (antes el formulario la pedía obligatoria pero el
  // backend igual la ignoraba por completo — ahora si se elige una, se manda de verdad a
  // Loyverse y se guarda en D1; si no se elige ninguna, sigue quedando "SIN CATEGORÍA").
  const categoryId = String(payload.categoryId || "").trim();
  const categoriaNombre = String(payload.categoriaNombre || "").trim();

  const { storeId } = await obtenerStoreId(env);

  // El IVA debe quedar activado en Loyverse desde la creación — sin esto, el producto
  // se crea "sin impuesto" y hay que activarlo a mano en Loyverse cada vez. Si por algún
  // motivo no se puede identificar el impuesto (ej. no está configurado en Loyverse
  // Back Office todavía), NO se bloquea la creación del producto — se avisa aparte para
  // que se active manualmente esta vez. Si el usuario desmarcó "IVA" a propósito (ej.
  // producto exento), no se intenta activar ni se avisa nada.
  let ivaTaxId = null;
  let taxIds = [];
  let avisoImpuesto = null;
  if (quiereIva) {
    try {
      ivaTaxId = await obtenerIvaTaxId(env);
      taxIds = [ivaTaxId];
    } catch (e) {
      avisoImpuesto = "⚠️ El producto se creó SIN impuesto activado (" + e.message + "). Actívalo a mano en Loyverse.";
    }
  }

  // "Inventario bajo" vive a nivel de tienda dentro de la variante, y Loyverse lo acepta
  // directo en la creación del ítem (portado de Marín 376) — mandarlo acá evita depender de
  // un segundo llamado a /inventory después, que antes fallaba en silencio para este campo.
  const storeVariant = { store_id: storeId, price: precio, pricing_type: "FIXED", available_for_sale: activo };
  if (trackStock && stockMinimo != null && !isNaN(stockMinimo) && stockMinimo >= 0) {
    storeVariant.low_stock = stockMinimo;
  }
  const nuevoItem = {
    item_name: nombre,
    track_stock: trackStock,
    sold_by_weight: soldByWeight,
    is_composite: false,
    tax_ids: taxIds,
    variants: [{
      sku: sku, barcode: barcode, cost: costo, default_price: precio, default_pricing_type: "FIXED",
      stores: [storeVariant]
    }]
  };
  if (categoryId) nuevoItem.category_id = categoryId;

  // Reintenta con el siguiente SKU si Loyverse dice que ya existe (choque poco probable,
  // pero posible si D1 quedó desactualizada respecto al catálogo real).
  let creado = null, intentos = 0;
  while (!creado) {
    nuevoItem.variants[0].sku = sku;
    nuevoItem.variants[0].stores[0].price = precio;
    try {
      creado = await loyversePost(env, "/items", nuevoItem);
    } catch (e) {
      const esDuplicado = /duplicate variant sku/i.test(e.message || "");
      if (!esDuplicado || intentos >= 20) throw e;
      intentos++; candidato++; sku = String(candidato);
    }
  }
  const v = creado && creado.variants && creado.variants[0];
  if (!v || !v.variant_id) throw new Error("Loyverse no devolvió la variante creada — no se pudo confirmar");

  // Verificación real: no basta con que el POST no haya dado error — hay que confirmar
  // contra lo que Loyverse efectivamente devolvió que el impuesto quedó asignado. Si no
  // quedó (ej. el ID de IVA cacheado en D1 estaba obsoleto), se reintenta UNA vez
  // re-detectando el impuesto desde cero (ignorando el caché) antes de rendirse y avisar.
  let ivaConfirmado = ivaTaxId ? (Array.isArray(creado.tax_ids) && creado.tax_ids.includes(ivaTaxId)) : false;
  if (ivaTaxId && !ivaConfirmado) {
    try {
      const ivaTaxIdFresco = await obtenerIvaTaxId(env, true); // forzarRefresco=true, ignora el caché
      const reenviado = await loyversePost(env, "/items", Object.assign({}, creado, { tax_ids: [ivaTaxIdFresco] }));
      ivaTaxId = ivaTaxIdFresco;
      creado = reenviado;
      ivaConfirmado = Array.isArray(creado.tax_ids) && creado.tax_ids.includes(ivaTaxIdFresco);
      if (!ivaConfirmado) {
        avisoImpuesto = "⚠️ El producto se creó pero el IVA no quedó activado en Loyverse (verificado tras reintento). Actívalo desde el botón 'Activar IVA' en la app o a mano en Loyverse.";
      }
    } catch (e) {
      avisoImpuesto = "⚠️ El producto se creó pero el IVA no quedó activado (" + e.message + "). Actívalo desde el botón 'Activar IVA' en la app o a mano en Loyverse.";
    }
  }

  // Guarda en D1 — Los Cumpas sigue clasificando principalmente por el proveedor de la
  // WebApp (no por categoría de Loyverse), pero si se eligió una categoría sí queda
  // registrada con su nombre real en vez del "SIN CATEGORÍA" fijo de antes.
  await run(env,
    `INSERT INTO productos (sku, id_loyverse, variant_id, nombre, categoria, proveedor, proveedor_id, sector, barcode, precio, costo, stock, sold_by_weight, track_stock, con_iva)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
    sku, creado.id, v.variant_id, nombre, categoriaNombre || "SIN CATEGORÍA", proveedor || null, proveedorId, sector || null, barcode, precio, costo, trackStock ? 0 : null, soldByWeight ? 1 : 0, trackStock ? 1 : 0, ivaConfirmado ? 1 : 0);
  if (proveedor) await run(env, "INSERT OR IGNORE INTO proveedores (nombre) VALUES (?)", proveedor);
  if (sector) await run(env, "INSERT OR IGNORE INTO sectores (nombre) VALUES (?)", sector);

  await run(env,
    `INSERT INTO auditoria (fecha, accion, sku, producto, categoria, id_loyverse, stock, motivo, responsable)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    fechaHoraDDMMAAAA(), "crear_producto", sku, nombre, categoriaNombre || "", creado.id, trackStock ? 0 : null, "Producto creado desde la app", payload.responsable || "");

  // Stock inicial opcional: usa el mismo camino de "recibir mercadería" si trae fecha de
  // vencimiento (para que el lote quede registrado desde el arranque), o lo fija directo por
  // /inventory. El stock MÍNIMO (aviso de inventario bajo) ya quedó guardado arriba, como
  // parte de la creación del ítem (storeVariant.low_stock) — no hace falta un segundo llamado
  // acá para eso.
  let stockFinal = trackStock ? 0 : null;
  const stockInicial = Number(payload.stockInicial) || 0;
  let avisoStock = null;
  if (trackStock && stockInicial > 0) {
    if (payload.fechaVencimiento) {
      const r = await accionLoteNuevo(env, { sku, cantidad: stockInicial, fechaVencimiento: payload.fechaVencimiento });
      stockFinal = r.nuevoStock != null ? r.nuevoStock : stockInicial;
    } else {
      try {
        await loyversePost(env, "/inventory", { inventory_levels: [{ variant_id: v.variant_id, store_id: storeId, stock_after: stockInicial }] });
        await run(env, "UPDATE productos SET stock = ? WHERE sku = ?", stockInicial, sku);
        stockFinal = stockInicial;
      } catch (e) {
        avisoStock = "⚠️ El producto se creó pero no se pudo guardar el stock inicial en Loyverse (" + e.message + "). Cárgalo a mano desde Recepción.";
      }
    }
  }

  // Anidado bajo "producto" (no plano) — el frontend (portado de Marín) lee j.producto.ref/
  // .nombre/.prov/.id/.vid/... (mismo patrón real de Marín: marin376-cloudflare/src/index.js
  // accionCrearProducto, que devuelve {producto:{...}}). Antes esto era plano, así que incluso
  // cuando el producto SÍ se creaba bien, j.producto quedaba undefined y la app mostraba
  // "Error del servidor: no se pudo crear el producto" — un falso negativo: el producto ya
  // estaba creado en Loyverse/D1, pero el aviso decía que había fallado.
  return {
    producto: {
      ref: sku, nombre, prov: proveedor || "SIN PROVEEDOR", id: creado.id, vid: v.variant_id,
      stock: stockFinal, precio, costo, track: trackStock, barcode, peso: soldByWeight
    },
    advertencia: avisoImpuesto || avisoStock || undefined
  };
}

// POST { action:'copiar_producto_externo', payload:{nombre,categoria,barcode,costo,precio,
//   trackStock,soldByWeight,stockMinimo,modo,responsable} } (portado de Marín 376) — recibe la
// copia de un producto desde EL OTRO LOCAL (Marín 376 ↔ Argomedo 455, llamado directo desde el
// navegador — ver botón "Copiar a [otro local]" en Ficha de producto). Empareja por CÓDIGO DE
// BARRAS: es el único dato que puede coincidir entre dos catálogos de Loyverse independientes —
// los SKU se generan por separado en cada sistema y nunca van a coincidir entre sí. NUNCA toca
// stock: un producto nuevo queda en 0 (no se manda stockInicial) y uno existente conserva el que
// ya tenía. modo:'todo' actualiza nombre/categoría/costo/precio/vendido-por-peso; modo:
// 'costo_precio' solo toca costo y precio. Si el producto no existe todavía acá, se crea igual
// en cualquiera de los dos modos — Loyverse exige nombre y categoría para cualquier producto
// nuevo. Proveedor/Sector (clasificación interna, solo-D1) y la imagen quedan fuera a propósito:
// son metadata propia de cada local, no del producto en sí.
async function accionCopiarProductoExterno(env, payload) {
  payload = payload || {};
  const barcode = String(payload.barcode || "").trim();
  if (!barcode) throw new Error("Este producto no tiene código de barras propio — hace falta para saber si ya existe en este local.");
  const nombre = String(payload.nombre || "").trim();
  if (!nombre) throw new Error("Falta el nombre del producto");
  const modo = payload.modo === "costo_precio" ? "costo_precio" : "todo";
  const responsable = payload.responsable || "Copiado desde el otro local";
  // Imagen: viaja como URL pública (la que ya sirve el Loyverse del local de origen) — se
  // descarga server-to-server y se sube al Loyverse de ESTE local recién al final, una vez que
  // el producto ya existe acá (hace falta su id_loyverse). No fatal: si falla, el resto de la
  // copia ya se hizo igual — se avisa en avisoImagen en vez de hacer fallar toda la copia.
  const imagenUrl = String(payload.imagen || "").trim();
  let avisoImagen = null;
  async function copiarImagenSiCorresponde(sku) {
    if (!imagenUrl) return;
    try { await accionSubirImagenProducto(env, { sku, image_url: imagenUrl }); }
    catch (e) { avisoImagen = "La imagen no se pudo copiar: " + e.message; }
  }

  const existente = await get(env, "SELECT sku FROM productos WHERE barcode = ?", barcode);

  if (existente) {
    const cambios = { sku: existente.sku, precio: payload.precio, costo: payload.costo, responsable };
    if (modo === "todo") {
      cambios.nombre = nombre;
      cambios.categoria = payload.categoria;
      cambios.soldByWeight = payload.soldByWeight;
    }
    const r = await accionEditarProducto(env, cambios);
    await copiarImagenSiCorresponde(existente.sku);
    return { ok: true, creado: false, sku: existente.sku, nombre: r.nombre || nombre, modo, avisoImagen };
  }

  const categoriaNombre = String(payload.categoria || "").trim();
  if (!categoriaNombre) throw new Error("Falta la categoría — no se puede crear el producto en este local sin ella");
  const cat = await accionCrearCategoria(env, { nombre: categoriaNombre });

  const creado = await accionCrearProducto(env, {
    nombre, categoryId: cat.categoria.id, categoriaNombre: cat.categoria.name, barcode,
    precio: payload.precio, coste: payload.costo,
    trackStock: payload.trackStock !== false, soldByWeight: !!payload.soldByWeight,
    stockMinimo: payload.stockMinimo, activo: true, responsable
  });
  await copiarImagenSiCorresponde(creado.producto.ref);
  return { ok: true, creado: true, sku: creado.producto.ref, nombre: creado.producto.nombre, modo, avisoImagen };
}

// Interruptor de los avisos push automáticos (riesgo de quiebre y vencimientos). Apagados: nadie los revisa y cada chequeo
// leía las tablas completas. El resto de la app (contadores y listas dentro de la web) no depende de esto.
const AVISOS_PUSH = false;

const _servidor = {
  async fetch(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return new Response(null, { headers: CORS_HEADERS });
    }

    const url = new URL(request.url);
    const accionUrl = url.searchParams.get("action") || "";

    // ---------- Uso de datos para la app (Respaldo en Supabase): descargas pesadas por día; siempre lee D1 real ----------
    if (accionUrl === "uso_diario" && request.method === "GET") {
      try { return json(await resumenUso(env.DB)); } catch (e) { return json({ ok: false, error: e.message }, 500); }
    }

    // ---------- Estado del espejo para la app (Más → Reportes → Respaldo en Supabase): solo conteos y sumas ----------
    // Van ANTES del cambio de modo: siempre leen D1 real (aunque la URL traiga ?db=supabase) y no pasan por el espejo.
    if (accionUrl === "espejo_comparar" && request.method === "GET") {
      try { return json(await migCompararRapido(env)); } catch (e) { return json({ ok: false, error: e.message }, 500); }
    }

    // ---------- Copia D1 -> Supabase (migración; protegida por el secreto MIGRACION_CLAVE) ----------
    if (env.__plataforma && (/^migrar_/.test(accionUrl) || accionUrl === "espejo_comparar")) return json({ ok: false, error: "Ya no hay D1: el servidor corre en Supabase." }, 410);
    if (/^migrar_(ui|vaciar|paso|finalizar|comparar|espejo)$/.test(accionUrl) && request.method === "GET") {
      if (!migAutorizado(env, url.searchParams.get("clave") || "")) return json({ ok: false, error: "No autorizado" }, 403);
      try {
        if (accionUrl === "migrar_ui") return new Response(paginaMigracion(url.searchParams.get("clave")), { headers: { "Content-Type": "text/html; charset=utf-8" } });
        if (accionUrl === "migrar_vaciar") return json(await migVaciar(env));
        if (accionUrl === "migrar_paso") return json(await migPaso(env, url.searchParams.get("tabla") || "", url.searchParams.get("desde") || 0));
        if (accionUrl === "migrar_finalizar") return json(await migFinalizar(env));
        if (accionUrl === "migrar_comparar") return json(await migComparar(env));
        if (accionUrl === "migrar_espejo") return json({ ok: true, activo: !!(env.SUPABASE_URL && env.SUPABASE_SERVICE_KEY && String(env.ESPEJO_SUPABASE || "1") !== "0"), ...estadoEspejo() });
      } catch (e) { return json({ ok: false, error: e.message }, 500); }
    }

    // ---------- Modo de prueba con Supabase (?db=supabase), SOLO LECTURA ----------
    // Misma lógica del servidor pero leyendo de Supabase en vez de D1. Ignora los webhooks de Loyverse, no guarda nada
    // y no lanza el respaldo de fondo: así Supabase no se aparta de Cloudflare por cambios hechos solo en la prueba.
    // env.__soloLectura: la función de Supabase en modo sombra (para comparar con Cloudflare antes del corte).
    const modoSupabase = url.searchParams.get("db") === "supabase" || env.__soloLectura === true;
    if (modoSupabase && env.__plataforma) {
      if (url.pathname === "/webhook/loyverse") return json({ ok: true, ignorado: "modo sombra" });
      if (request.method === "POST") return json({ ok: false, error: "Modo sombra: solo lectura." }, 403);
      env = { ...env, DB: crearDB(soloLectura(env.__transporte)), __modo: "supabase" };
    } else if (modoSupabase) {
      if (!env.SUPABASE_URL || !env.SUPABASE_SERVICE_KEY) return json({ ok: false, error: "Supabase no está configurado en el servidor" }, 500);
      if (url.pathname === "/webhook/loyverse") return json({ ok: true, ignorado: "modo de prueba Supabase" });
      if (request.method === "POST") return json({ ok: false, error: "El modo de prueba (Supabase) es solo para mirar. Para guardar usa la app normal: se guarda en las dos bases." }, 403);
      env = { ...env, DB: crearDB(soloLectura(crearTransporteSupabase({ url: env.SUPABASE_URL, key: env.SUPABASE_SERVICE_KEY, columnar: String(env.COLUMNAR || "1") !== "0" }))), __modo: "supabase" };
    } else {
      env = conEspejo(env, ctx); // cada escritura en D1 se repite en Supabase en segundo plano
    }

    // POST /webhook/loyverse — Loyverse envía su propio formato de body (no el
    // {action,payload} de la app), así que se atiende aparte y antes del parseo
    // genérico de abajo.
    if (request.method === "POST" && url.pathname === "/webhook/loyverse") {
      try {
        await asegurarTablas(env);
        return await manejarWebhookLoyverse(request, env, url);
      } catch (e) {
        return json({ ok: false, error: e.message }, 500);
      }
    }

    let action = url.searchParams.get("action");
    let payload = null;

    // Las acciones que ESCRIBEN datos (recibir mercadería, etc.) llegan por POST con
    // un body JSON { action, payload } — las de solo lectura siguen usando GET.
    if (request.method === "POST") {
      try {
        const body = await request.json();
        action = body.action || action;
        payload = body.payload || null;
      } catch (e) {
        return json({ ok: false, error: "Body inválido: se esperaba JSON" }, 400);
      }
    }

    try {
      // GET /?action=stream  →  conexión SSE en tiempo real: el celular queda "escuchando"
      // y el servidor le avisa apenas cambia algo en D1 (webhook, sync manual, ajuste,
      // vencimiento, etc.), sin que el celular tenga que preguntar. Requiere el binding
      // de Durable Object REALTIME_HUB desplegado (ver wrangler.toml / dashboard).
      if (action === "stream") {
        if (!env.REALTIME_HUB) {
          return json({ ok: false, error: "REALTIME_HUB no está configurado todavía (falta el binding del Durable Object)." }, 503);
        }
        const id = env.REALTIME_HUB.idFromName("global");
        const stub = env.REALTIME_HUB.get(id);
        const subscribeUrl = new URL(request.url);
        subscribeUrl.pathname = "/subscribe";
        return stub.fetch(new Request(subscribeUrl.toString(), { headers: request.headers }));
      }

      // GET /?action=setup  →  crea las tablas D1 si no existen
      if (action === "setup") {
        await asegurarTablas(env);
        return json({ ok: true, mensaje: "Tablas D1 verificadas/creadas correctamente." });
      }

      // GET /?action=test_loyverse  →  prueba que el token funcione
      if (action === "test_loyverse") {
        const data = await probarLoyverse(env);
        return json({ ok: true, tiendas: data.stores || data });
      }

      // GET /?action=store_id  →  detecta (o confirma) el store_id guardado
      if (action === "store_id") {
        const info = await obtenerStoreId(env);
        return json({ ok: true, ...info });
      }

      // GET /?action=reset_store_id  →  borra el store_id guardado (por si quedó mal
      // detectado, ej. token equivocado apuntando a otra tienda). La próxima llamada a
      // store_id o sync lo vuelve a detectar desde cero con el token que esté vigente.
      if (action === "reset_store_id") {
        await run(env, "DELETE FROM config WHERE clave = 'store_id'");
        return json({ ok: true, mensaje: "store_id borrado. Se detectará de nuevo en la próxima sincronización." });
      }

      // GET /?action=reset_iva_tax_id  →  borra el ID de impuesto IVA guardado en caché
      // (por si quedó apuntando a un impuesto viejo/incorrecto). La próxima creación o
      // activación de IVA lo vuelve a detectar desde cero contra Loyverse.
      if (action === "reset_iva_tax_id") {
        await run(env, "DELETE FROM config WHERE clave = 'iva_tax_id'");
        return json({ ok: true, mensaje: "iva_tax_id borrado. Se detectará de nuevo en la próxima creación/activación de IVA." });
      }

      // GET /?action=sync  →  trae el catálogo completo de Loyverse y lo guarda en D1
      if (action === "sync" || action === "full") {
        // Marín espera de vuelta el payload completo del dashboard (con synced/syncMsg),
        // no solo el resultado del sync — así el mismo botón "Sincronizar" reemplaza los
        // datos en pantalla sin necesitar un segundo request.
        let synced = false, syncMsg = "";
        try {
          const resultado = await sincronizarCatalogo(env);
          await marcarCatalogoActualizado(env);
          synced = true;
          syncMsg = "Catálogo sincronizado" + (resultado && resultado.total != null ? ": " + resultado.total + " productos" : "");
        } catch (err) { syncMsg = err.message; }
        // "Vendidos hoy" se alimenta normalmente solo del webhook receipts.update en tiempo
        // real (ver comentario de accionSyncVentas) — si el webhook nunca llegó a instalarse
        // bien en Loyverse, o se perdió algún evento, apretar Sincronizar/Catálogo debía
        // reflejar igual las ventas del día sin depender de eso. Se trae 1 día hacia atrás
        // (ventana rodante de 24h, cubre sobrado el día completo en hora de Chile) — best
        // effort, no rompe el sync del catálogo si falla.
        try { await accionSyncVentas(env, 1); await marcarCatalogoActualizado(env); } catch (err) { /* el catálogo ya sincronizó igual */ }
        // Clasificación ABC (Riesgo de quiebre, Sin costo, sugerido de precio): antes SOLO se
        // recalculaba si alguien entraba a "Sin costo" y apretaba "Recalcular" a mano — si eso
        // nunca pasó (catálogo recién migrado, o simplemente nadie lo tocó todavía),
        // clasificacion_abc queda vacía para siempre y "Solo clase A" en Riesgo de quiebre
        // muestra 0 aunque sí haya productos de alta rotación. Se recalcula sola en cada
        // sync completo ("Catálogo"), no en el liviano ("Sincronizar"), para no recomputar
        // sobre las ventas de 30 días cada pocos segundos.
        if (action === "full") {
          try { await calcularABC(env, 30); await marcarCatalogoActualizado(env); } catch (err) { /* el catálogo ya sincronizó igual */ }
        }
        // La app manda ?desde=N en el sync automático: tras sincronizar con Loyverse responde solo lo que cambió.
        const desdeCambios = url.searchParams.get("desde");
        if (action === "sync" && desdeCambios !== null && !modoSupabase) return json({ ...(await payloadCambios(env, desdeCambios)), synced, syncMsg });
        return json(await payloadDashboard(env, synced, syncMsg));
      }

      // GET /?action=catalogo  →  devuelve TODO el catálogo compacto desde D1 (sin tocar
      // Loyverse) — esto es lo que el frontend carga una vez al abrir la app.
      if (action === "catalogo") {
        const items = await catalogoCompacto(env);
        // Mínimos/empaques de pedido configurados a mano (Proveedores → Configuración)
        // — se mandan siempre junto al catálogo para que el frontend los aplique sin
        // pedir nada aparte, mismo criterio que usa Marín 376.
        let multiplos = {}, empaques = {}, palabras = {};
        try { ({ multiplos, empaques, palabras } = await obtenerMultiplosProducto(env)); } catch (e) { /* tabla recién creada, sin filas todavía */ }
        // "Ya pedido a X" — pedidos confirmados que todavía no se recibieron.
        let pendientes = {};
        try { pendientes = await obtenerPedidosPendientesPorSku(env); } catch (e) { /* columna recién migrada, sin filas todavía */ }
        return json({ ok: true, items, total: items.length, multiplos, empaques, palabras, pendientes });
      }

      // GET /?action=ultima_actualizacion  →  devuelve solo la marca de tiempo del
      // último cambio en el catálogo. Consulta muy liviana (una fila de `config`),
      // pensada para que el frontend la pregunte cada 15-20s y solo pida el catálogo
      // completo si de verdad cambió algo.
      if (action === "ultima_actualizacion") {
        const { results: filas } = await env.DB.prepare("SELECT clave, valor FROM config WHERE clave IN ('catalogo_actualizado_en', 'version_completa')").all();
        const m = {}; (filas || []).forEach(f => { m[f.clave] = f.valor; });
        return json({ ok: true, actualizadoEn: m.catalogo_actualizado_en || null, versionCompleta: m.version_completa || "" });
      }

      // App de etiquetas del POS: catálogo liviano y por cambios, búsqueda a pedido y ficha corta (ver etiquetas.js).
      if (request.method === "GET" && /^(catalogo_etiquetas|categorias_etiquetas|buscar_etiquetas|ficha_etiqueta)$/.test(action)) {
        const db = {
          todas: async (sql, ...p) => ((await (p.length ? env.DB.prepare(sql).bind(...p) : env.DB.prepare(sql)).all()).results) || [],
          uno: (sql, ...p) => get(env, sql, ...p)
        };
        const r = await atenderEtiquetas(action, url, db, "prioridad");   // lote "más urgente", como ficha_producto de Argomedo
        return json(r, r.ok === false ? 400 : 200);
      }

      // GET /?action=panel_ligero  →  refresco liviano: stock de todos los productos + ventas de los vendidos hoy.
      if (action === "panel_ligero") {
        if (!modoSupabase && ctx && ctx.waitUntil) ctx.waitUntil(respaldoLoyverseSegundoPlano(env).catch(() => {}));
        return json(await payloadLigero(env));
      }

      // GET /?action=panel_cambios&desde=N  →  solo lo que cambió desde N (ver payloadCambios). Igual que la carga
      // completa, repasa en segundo plano ventas y stock contra Loyverse (por si un webhook se perdió).
      if (action === "panel_cambios") {
        if (!modoSupabase && ctx && ctx.waitUntil) ctx.waitUntil(respaldoLoyverseSegundoPlano(env).catch(() => {}));
        return json(await payloadCambios(env, url.searchParams.get("desde")));
      }

      // POST { action:'lote_nuevo', payload:{...} }  →  recibe mercadería: suma stock
      // en Loyverse, registra el lote de vencimiento, y opcionalmente actualiza costo/precio.
      if (action === "lote_nuevo") {
        const resultado = await accionLoteNuevo(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'crear_producto', payload:{...} }  →  crea un producto nuevo en
      // Loyverse (SKU asignado automáticamente) y lo guarda en D1.
      if (action === "crear_producto") {
        const resultado = await accionCrearProducto(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'copiar_producto_externo', payload:{nombre,categoria,barcode,costo,
      //   precio,trackStock,soldByWeight,stockMinimo,modo,responsable} } → recibe la copia de
      // un producto desde el otro local (Marín 376), empareja por código de barras.
      if (action === "copiar_producto_externo") {
        const resultado = await accionCopiarProductoExterno(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'habilitar_track_stock', payload:{sku} }  →  activa el seguimiento
      // de inventario de un producto que se creó sin esa opción en Loyverse.
      if (action === "habilitar_track_stock") {
        const resultado = await accionHabilitarTrackStock(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'activar_iva', payload:{sku} }  →  activa el impuesto IVA en
      // Loyverse para un producto que se creó/quedó sin él.
      if (action === "activar_iva") {
        const resultado = await accionActivarIva(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'ajustar_stock', payload:{sku,cantidad,motivo,responsable} }  →
      // corrige el stock a mano (conteo, merma, duplicado) y deja registro en auditoría.
      // POST { action:'reconteo_bodega', payload:{sku,cantidad,responsable} } → conteo en bodega (no cambia stock).
      if (action === "reconteo_bodega") { const r = await accionReconteoBodega(env, payload); if (r.stockNuevo != null) await marcarCatalogoActualizado(env); return json({ ok: true, ...r }); }

      if (action === "ajustar_stock") {
        const resultado = await accionAjustarStock(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=historial_producto&sku=XXXXX[&limit=N]  →  últimos movimientos
      // (recepciones, ajustes, ediciones) de un producto, para mostrar el historial en
      // la app. limit es opcional (default 30) — Caja surtida lo usa con limit=1 para
      // traer solo el último movimiento sin pedir de más.
      if (action === "historial_producto") {
        const sku = String(url.searchParams.get("sku") || "").trim();
        if (!sku) return json({ ok: false, error: "Falta el parámetro sku" }, 400);
        const limitParam = Number(url.searchParams.get("limit"));
        const historial = await historialProducto(env, sku, limitParam > 0 ? limitParam : null);
        return json({ ok: true, historial });
      }

      // GET /?action=proveedores_sectores  →  catálogos para el buscador de Proveedor/Sector.
      if (action === "proveedores_sectores") {
        const r = await catalogoProveedoresSectores(env);
        return json({ ok: true, ...r });
      }

      // POST { action:'crear_proveedor', payload:{nombre} }
      if (action === "crear_proveedor") {
        const resultado = await accionCrearProveedor(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'crear_sector', payload:{nombre} }
      if (action === "crear_sector") {
        const resultado = await accionCrearSector(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'renombrar_proveedor', payload:{id,nombre} }
      if (action === "renombrar_proveedor") {
        const resultado = await accionRenombrarProveedor(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'renombrar_sector', payload:{actual,nuevo} }
      if (action === "renombrar_sector") {
        const resultado = await accionRenombrarSector(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'crear_categoria', payload:{nombre} } → crea una categoría
      // nueva directo en Loyverse (sin duplicar si ya existe).
      if (action === "crear_categoria") {
        const resultado = await accionCrearCategoria(env, payload);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=vencimientos[&estado=Pendiente|Revisado|todos][&sku=XXXX]
      // → lotes con fecha de vencimiento, con días restantes y urgencia calculados.
      if (action === "lotes_ingresados") {
        await asegurarTablas(env);
        const resultado = await repLotesIngresados(env, url.searchParams.get("q"), url.searchParams.get("filtro"), url.searchParams.get("limit"), url.searchParams.get("offset"));
        return json({ ok: true, ...resultado });
      }
      if (action === "vencimientos") {
        const estado = url.searchParams.get("estado") || "";
        const sku = url.searchParams.get("sku") || "";
        const lista = await listaVencimientos(env, { estado, sku });
        // `lotes` (además de `lista`) — Marín Pedidos espera esta clave; se manda la
        // misma lista con los nombres de campo que su frontend usa (filaIndex/etc).
        const lotes = lista.map(r => ({
          filaIndex: r.id, sku: r.sku, nombre: r.producto, categoria: r.categoria, unidad: r.unidad,
          lote: r.lote, cantidad: r.cantidad, fechaVencimiento: r.fecha_vencimiento, estado: r.estado,
          prioridad: r.prioridad, accion: r.accion, precioRecomendado: r.precio_recomendado || null,
          costoUsado: r.costo_usado || null, costoOrigen: r.costo_origen, fechaRetiro: r.fecha_retiro || null,
          informadoVendedor: r.informado_vendedor || null
        }));
        // ?compacto=1: para el aviso de vencidos la app solo necesita unos pocos campos; sin `lista` (los mismos lotes con
        // todas las columnas, que duplicaba el tamaño). Ver cargarVencidosPendientes.
        if (url.searchParams.get("compacto") === "1") {
          return json({ ok: true, lotes: lotes.map(l => ({ filaIndex: l.filaIndex, sku: l.sku, nombre: l.nombre, categoria: l.categoria,
            cantidad: l.cantidad, fechaVencimiento: l.fechaVencimiento, estado: l.estado, informadoVendedor: l.informadoVendedor })) });
        }
        return json({ ok: true, lotes });   // `lista` (los mismos lotes con todas las columnas) no la usa la app: duplicaba el tamaño
      }

      // GET /?action=recalcular_vencimientos → recalcula estado/prioridad/acción/precio
      // recomendado de todos los lotes activos (motor de Marín 376, ver calcularLote).
      if (action === "recalcular_vencimientos") {
        const recalculados = await recalcularVencimientosD1(env);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, recalculados });
      }

      // POST { action:'vencimiento_estado', payload:{id,estado,responsable,retirarStock,cantidadRetiro} }
      // → cambia el estado de un lote (Revisado/Cambiado/Descuento recibido/Desechado),
      //   descontando stock en Loyverse si corresponde retiro de góndola.
      if (action === "vencimiento_estado") {
        const resultado = await accionVencimientoEstado(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'revisar_lote', payload:{filaIndex,revisadoPor,resultado,cantidad?} } →
      // cierra o retira un lote (portado de Marín 376, Fase 2 — ver accionRevisarLote).
      // Respuesta envuelta en `fila`, como la espera el frontend de Marín.
      // POST { action:'marcar_informado', payload:{filaIndexes,informadoPor} } → San Jorge: lotes informados al vendedor.
      if (action === "marcar_informado") {
        const r = await accionMarcarInformado(env, payload);
        await marcarCatalogoActualizado(env);
        return json(r);
      }
      if (action === "revision_vencidos_plan") {
        return json(await accionRevisionVencidosPlan(env, payload));
      }
      if (action === "revision_vencidos_aplicar") {
        const r = await accionRevisionVencidosAplicar(env, payload);
        await marcarCatalogoActualizado(env);
        return json(r);
      }
      if (action === "revisar_lote") {
        const resultado = await accionRevisarLote(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'marcar_cambiado', payload:{filaIndex,cantidadCambiada?,nuevaFechaVencimiento?,revisadoPor} }
      // → cierra un lote "Retirado" porque el proveedor ya lo repuso (portado de Marín
      // 376, Fase 2 — ver accionMarcarCambiado).
      if (action === "marcar_cambiado") {
        const resultado = await accionMarcarCambiado(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'vencimiento_eliminar', payload:{id,responsable} } → borra un
      // lote de vencimientos (no toca stock ni Loyverse).
      if (action === "vencimiento_eliminar") {
        const resultado = await accionEliminarLoteVencimiento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'eliminar_lote', payload:{filaIndex,sku,cantidad,responsable} } →
      // mismo borrado de lote de Marín Pedidos (Fase 2, desde Ficha de producto), pero
      // opcionalmente revierte stock en Loyverse si se manda `cantidad`. Respuesta
      // envuelta en `fila` porque así la espera el frontend de Marín.
      if (action === "eliminar_lote") {
        const resultado = await accionEliminarLoteVencimiento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'eliminar_movimiento_stock', payload:{id} } → borra un movimiento
      // de RECEPCIÓN duplicado y revierte el stock sumado (portado de Marín 376, Fase 2).
      if (action === "eliminar_movimiento_stock") {
        const resultado = await accionEliminarMovimientoStock(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'finalizar_pedido_incompleto', payload:{skus} } → un pedido
      // confirmado cuyos productos no llegaron vuelve a estar disponible para pedirse
      // (portado de Marín 376, Fase 2).
      if (action === "finalizar_pedido_incompleto") {
        const resultado = await accionFinalizarPedidoIncompleto(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'marcar_descuento_factura', payload:{filaIndex,montoDescuento,revisadoPor} }
      // → cierra un lote "Retirado" cuando el proveedor lo cambió con descuento en la
      // factura en vez de reponer el producto físico.
      if (action === "marcar_descuento_factura") {
        const resultado = await accionMarcarDescuentoFactura(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'vencimiento_fecha', payload:{id,fechaVencimiento,responsable} }
      // → corrige la fecha de vencimiento de un lote ya creado.
      if (action === "vencimiento_fecha" || action === "editar_fecha_venc") {
        const resultado = await accionEditarFechaVencimiento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'registrar_merma', payload:{sku,cantidad,costoManual,motivo,responsable,lote} }
      // → registra una merma (pérdida): guarda el registro en `mermas` con el costo
      //   de Loyverse (o el digitado a mano si el producto no lo tiene cargado) y
      //   descuenta el stock en Loyverse, igual que un ajuste negativo.
      if (action === "registrar_merma" || action === "merma") {
        const resultado = await accionMerma(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, fila: resultado });
      }

      // POST { action:'consumo_interno', payload:{items:[{sku,cantidad,costoManual}],responsable} }
      // → registra varias mermas de una con motivo fijo "consumo_interno".
      if (action === "consumo_interno") {
        const resultado = await accionConsumoInterno(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'merma_lote', payload:{items:[{sku,cantidad,costoManual,origen,lote}],motivo,responsable} }
      // → registra varios productos en un solo lote de merma, motivo/responsable compartidos.
      if (action === "merma_lote") {
        const resultado = await accionMermaLote(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=historial_mermas[&sku=XXXX][&dias=30][&limit=200]  →  historial
      // de mermas registradas, más reciente primero, con total de costo y cantidad.
      if (action === "historial_mermas") {
        const sku = url.searchParams.get("sku") || "";
        const dias = url.searchParams.get("dias") || "";
        const limit = url.searchParams.get("limit") || "";
        const resultado = await historialMermas(env, { sku, dias, limit });
        return json({ ok: true, ...resultado });
      }

      // POST { action:'merma_motivo', payload:{id,motivo,responsable} } → corrige el
      // motivo de una merma ya registrada (no vuelve a tocar el stock).
      if (action === "merma_motivo" || action === "corregir_motivo_merma") {
        const resultado = await accionMermaMotivo(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'eliminar_merma', payload:{filaIndex} } → deshace una merma
      // registrada por error, restaurando el stock en Loyverse.
      if (action === "eliminar_merma") {
        const resultado = await accionEliminarMerma(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=llegadas → productos con stock que subió directo en Loyverse
      // (sin pasar por Recibir mercadería ni un ajuste de la app) y todavía no
      // tienen fecha de vencimiento asignada.
      if (action === "llegadas") {
        const lista = await repLlegadasPendientes(env);
        return json({ ok: true, llegadas: lista });
      }

      // GET /?action=productos_por_revisar → productos a los que les falta proveedor y/o sector
      // (misma lista que usa Marín en Recién llegado para clasificarlos uno tras otro).
      if (action === "productos_por_revisar") {
        const { results } = await env.DB.prepare(
          `SELECT p.sku, p.nombre, p.categoria, p.proveedor_id, pr.nombre AS proveedor_nombre, p.sector
           FROM productos p LEFT JOIN proveedores pr ON pr.id = p.proveedor_id
           WHERE p.proveedor_id IS NULL OR p.sector IS NULL ORDER BY p.nombre LIMIT 3000`
        ).all();
        return json({ ok: true, productos: results, total: results.length });
      }

      // POST { action:'asignar_llegada', payload:{filaIndex,fechaVencimiento} } →
      // crea el lote de vencimiento para esa llegada (el stock ya estaba sumado).
      if (action === "asignar_llegada") {
        const resultado = await accionAsignarLlegada(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'ignorar_llegada', payload:{filaIndex} } → descarta la
      // llegada sin asignarle fecha.
      if (action === "ignorar_llegada") {
        const resultado = await accionIgnorarLlegada(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=historial_prestamos[&limite=100] → préstamos de mercadería con
      // Marín 376 (pendientes y devueltos) + resumen de valor pendiente.
      if (action === "historial_prestamos") {
        const limite = url.searchParams.get("limite") || "";
        const resultado = await repHistorialPrestamos(env, Number(limite) || undefined);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=lotes_abiertos&sku=… → lotes todavía abiertos de un producto (más nuevo primero), para elegir
      // de cuál salen las unidades dañadas en Merma.
      if (action === "lotes_abiertos") {
        const sku = String(url.searchParams.get("sku") || "").trim();
        const { results: filas } = await env.DB.prepare(
          "SELECT id, cantidad, fecha_vencimiento, fecha_ingreso, estado FROM vencimientos WHERE sku = ? " +
          "AND estado NOT IN ('Revisado','Retirado','Cambiado','Descuento recibido','Desechado') AND COALESCE(descuento_activo,0) = 0 ORDER BY id DESC").bind(sku).all();
        return json({ ok: true, lotes: filas.map(f => ({ filaIndex: f.id, cantidad: f.cantidad, fechaVencimiento: f.fecha_vencimiento, fechaIngreso: f.fecha_ingreso, estado: f.estado })) });
      }

      // POST { action:'registrar_prestamo', payload:{sku,direccion,cantidad,costoManual,responsable,nota} }
      if (action === "registrar_prestamo") {
        const resultado = await accionRegistrarPrestamo(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'devolver_prestamo', payload:{id} }
      if (action === "devolver_prestamo") {
        const resultado = await accionDevolverPrestamo(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=recargar_historial → botón de respaldo de Marín 376 para
      // reconstruir su ventana rodante de ventas tras un corte de webhooks. La tabla
      // `ventas` de Los Cumpas es permanente y nunca se purga (no es una ventana
      // rodante), así que acá no hay nada que "reconstruir" — se responde con el mismo
      // contrato que espera el frontend (payload completo del dashboard) para que el
      // botón no falle, con un mensaje que refleja lo que realmente pasó.
      if (action === "recargar_historial") {
        const resultado = await payloadDashboard(env, true, "El historial de ventas de Los Cumpas no se purga — no había nada que recargar.");
        return json(resultado);
      }

      // GET /?action=catalogo_crear → categorías e impuestos de Loyverse, para los
      // combobox del formulario "Crear producto".
      if (action === "catalogo_crear") {
        const [cats, taxes] = await Promise.all([
          loyverseGetAll(env, "/categories", "categories"),
          loyverseGetAll(env, "/taxes", "taxes")
        ]);
        return json({
          ok: true,
          categorias: cats.map(c => ({ id: c.id, name: c.name })),
          impuestos: taxes.map(t => ({ id: t.id, name: t.name, rate: t.rate }))
        });
      }

      // GET /?action=ver_logs[&n=30] → últimos eventos del log interno (avisos push,
      // chequeos programados, errores de sync) para depurar sin acceso a Cloudflare.
      if (action === "ver_logs") {
        const n = Math.min(Number(url.searchParams.get("n")) || 30, 200);
        const { results: logs } = await env.DB.prepare("SELECT * FROM logs ORDER BY id DESC LIMIT ?").bind(n).all();
        return json({ ok: true, logs });
      }

      // GET /?action=categorias_resumen → resumen de categorías de Loyverse con
      // cuántos productos les faltan proveedor/sector (Mapeo de categorías).
      if (action === "categorias_resumen") {
        const resultado = await repCategoriasResumen(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=categoria_productos&categoria=XXXX → productos de una categoría,
      // para el modo "seleccionar dentro de la categoría" de Mapeo de categorías.
      if (action === "categoria_productos") {
        const categoria = url.searchParams.get("categoria") || "";
        if (!categoria) return json({ ok: false, error: "Falta el parámetro categoria" }, 400);
        const resultado = await repCategoriaProductos(env, categoria);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'mapear_categoria', payload:{categoria,proveedor,sector,skus?} }
      if (action === "mapear_categoria") {
        const resultado = await accionMapearCategoria(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'guardar_clasificacion', payload:{patron,proveedor,sector} } →
      // guarda un patrón aprendido a mano, sin IA.
      if (action === "guardar_clasificacion") {
        const resultado = await accionGuardarClasificacion(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'clasificar_producto', payload:{nombre,categoria} } → sugiere
      // proveedor+sector (patrón aprendido, o IA si no hay ninguno — requiere
      // ANTHROPIC_API_KEY). No escribe nada: el frontend confirma con
      // guardar_clasificacion o editar_producto.
      if (action === "clasificar_producto") {
        const resultado = await accionClasificarProducto(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'buscar_imagen_producto', payload:{nombre} } → candidatos de foto
      // vía Searlo (requiere SEARLO_API_KEY).
      if (action === "buscar_imagen_producto") {
        const resultado = await accionBuscarImagenProducto(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'quitar_fondo_producto', payload:{image_base64} } → recorte con
      // remove.bg (requiere REMOVEBG_API_KEY). Devuelve un preview, no sube nada solo.
      // POST { action:'ajustar_color_producto', payload:{image_base64} } → la IA (Gemini, gratis) sugiere brillo/contraste/color.
      // POST { action:'embellecer_foto_producto', payload:{image_base64} } → IA generativa de Cloudflare (FLUX.2): opcional, puede alterar textos.
      if (action === "embellecer_foto_producto") {
        const r = await embellecerFotoConIA(env, { imagenB64: payload && payload.image_base64, mediaType: payload && payload.media_type });
        return json({ ok: true, ...r });
      }
      if (action === "ajustar_color_producto") {
        const ajustes = await ajustarColorConIA(env, { imagenB64: payload && payload.image_base64, mediaType: payload && payload.media_type });
        return json({ ok: true, ajustes });
      }
      if (action === "quitar_fondo_producto") {
        const resultado = await accionQuitarFondoProducto(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'subir_imagen_producto', payload:{sku,image_url|image_base64,content_type} }
      // → sube la imagen elegida a Loyverse. Solo necesita LOYVERSE_API_TOKEN (ya configurado).
      if (action === "subir_imagen_producto") {
        const resultado = await accionSubirImagenProducto(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=capacidades → qué secretos externos están cargados (nunca los
      // valores) — el frontend usa esto para deshabilitar preventivamente los botones
      // de búsqueda de fotos / quitar fondo, con un aviso claro, en vez de dejar que
      // el usuario los intente para nada.
      if (action === "capacidades") {
        return json({
          ok: true,
          capacidades: {
            buscar_imagen: !!env.SEARLO_API_KEY,
            quitar_fondo: !!env.REMOVEBG_API_KEY,
            clasificar_ia: hayIA(env)
          }
        });
      }

      // GET /?action=abc  →  última clasificación ABC calculada (sku, clase, % de
      // participación, venta total). Vacío hasta el primer "abc_calcular".
      if (action === "abc") {
        const lista = await repABC(env);
        return json({ ok: true, abc: lista });
      }

      // GET /?action=abc_calcular[&periodo=30]  →  recalcula la clasificación ABC
      // sobre las ventas de los últimos N días (por defecto 30) y la deja guardada.
      if (action === "abc_calcular") {
        const periodo = url.searchParams.get("periodo") || 30;
        const resultado = await calcularABC(env, periodo);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'sugerir_precio_abc', payload:{sku,margen} } → calcula el precio
      // sugerido SIN aplicarlo (vista previa antes de aplicar_precio_abc).
      if (action === "sugerir_precio_abc") {
        const resultado = await accionSugerirPrecioABC(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'aplicar_precio_abc', payload:{sku,margen,usar_psicologico,responsable} }
      // → calcula el precio sugerido (costo / (1 - margen), redondeado a .90/.50 si
      //   corresponde) y lo aplica en Loyverse + D1.
      if (action === "aplicar_precio_abc") {
        const resultado = await accionAplicarPrecioABC(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=sincosto  →  productos con seguimiento de inventario activo
      // pero sin costo cargado en Loyverse (usa 'editar_producto' para guardarlo).
      if (action === "sincosto") {
        const reporte = await repSinCosto(env);
        return json({ ok: true, reporte });
      }

      // GET /?action=config_categorias  →  categorías marcadas para gestionarse
      // por "cambio con proveedor" al vencer.
      if (action === "config_categorias") {
        const categoriasCambio = await repCategoriasCambio(env);
        return json({ ok: true, categoriasCambio });
      }

      // POST { action:'config_categoria_cambio', payload:{categoria,activo} } →
      // marca/desmarca una categoría como "cambio con proveedor".
      if (action === "config_categoria_cambio") {
        const resultado = await accionConfigCategoriaCambio(env, payload);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=consumo_categoria[&dias=30]  →  costo total de mermas por
      // "consumo_interno", agrupado por categoría, en los últimos N días.
      if (action === "consumo_categoria") {
        const dias = url.searchParams.get("dias") || 30;
        const resumen = await repConsumoCategoria(env, dias);
        return json({ ok: true, resumen });
      }

      // GET /?action=ventas_series[&desde=AAAA-MM-DD&hasta=AAAA-MM-DD|&dias=90]  →
      // filas crudas para el gráfico "Ventas por día" (portado de Marín 376, Fase 2).
      if (action === "ventas_series") {
        const r = await repVentasSeries(env, url.searchParams.get("desde"), url.searchParams.get("hasta"), url.searchParams.get("dias"));
        return json({ ok: true, ...r });
      }

      // GET /?action=mermas_series[&dias=180]  →  filas crudas para el gráfico
      // "Mermas por día" (portado de Marín 376, Fase 2).
      if (action === "mermas_series") {
        const r = await repMermasSeries(env, url.searchParams.get("dias"));
        return json({ ok: true, ...r });
      }

      // GET /?action=diag_proveedores[&nombre=XXX]  →  diagnóstico de solo lectura para
      // "Gestionar proveedores" (portado de Marín 376, Fase 2).
      if (action === "diag_proveedores") {
        const r = await repDiagProveedores(env, url.searchParams.get("nombre"));
        return json({ ok: true, ...r });
      }

      // GET /?action=diag_producto&nombre=XXX — diagnóstico de solo lectura: todas las filas
      // de productos cuyo nombre contiene el texto buscado (case-insensitive), sin importar
      // categoría. Sirve para encontrar SKUs duplicados del mismo producto (ej. creados por
      // reintentos antes del fix de accionCrearProducto devolviendo la respuesta sin envolver).
      if (action === "diag_producto") {
        const nombreFiltro = url.searchParams.get("nombre") || "";
        const { results: coincidencias } = await env.DB.prepare(
          "SELECT sku, nombre, id_loyverse, variant_id, categoria, proveedor, sector, stock, precio, costo, barcode FROM productos WHERE UPPER(nombre) LIKE UPPER(?) ORDER BY sku"
        ).bind("%" + nombreFiltro + "%").all();
        return json({ ok: true, coincidencias });
      }

      // GET /?action=diag_fiados — diagnóstico de solo lectura para probar el flujo real de
      // Fiados: últimas ventas registradas (confirma si el webhook receipts.update está
      // llegando en absoluto), últimos fiados/líneas creados (confirma si el nombre del método
      // de pago coincidió), y la configuración guardada tal cual quedó en `config`.
      if (action === "diag_fiados") {
        const { results: ultimasVentas } = await env.DB.prepare(
          "SELECT receipt_id, sku, cantidad, fecha_venta, venta FROM ventas ORDER BY rowid DESC LIMIT 10").all();
        const { results: ultimosFiados } = await env.DB.prepare(
          "SELECT id, cliente_id, receipt_id_loyverse, monto_total, estado, fecha_hora FROM fiados ORDER BY id DESC LIMIT 10").all();
        const { results: ultimasLineas } = await env.DB.prepare(
          "SELECT id, fiado_id, sku, producto_nombre, cantidad, precio_unitario FROM fiados_lineas ORDER BY id DESC LIMIT 10").all();
        const { results: configFiados } = await env.DB.prepare(
          "SELECT clave, valor FROM config WHERE clave LIKE 'fiados_%'").all();
        return json({ ok: true, ultimasVentas, ultimosFiados, ultimasLineas, configFiados });
      }

      // GET /?action=migrar_mayusculas — de una sola vez, ver comentario de migrarMayusculas().
      if (action === "migrar_mayusculas") {
        const r = await migrarMayusculas(env);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...r });
      }

      // GET /?action=redondear_precios_comercial[&dry=1]  →  ver comentario de
      // accionRedondearPreciosComercial(). Con &dry=1 solo previsualiza, sin tocar nada.
      if (action === "redondear_precios_comercial") {
        const dry = url.searchParams.get("dry") === "1";
        const r = await accionRedondearPreciosComercial(env, dry);
        if (!dry) await marcarCatalogoActualizado(env);
        return json({ ok: true, ...r });
      }

      // GET /?action=recepciones_negativas  →  productos recibidos en las últimas 2
      // semanas que hoy siguen con stock negativo (portado de Marín 376, Fase 2).
      if (action === "bonificados") {
        return json({ ok: true, ...(await repBonificados(env, url.searchParams.get("dias"))) });
      }
      if (action === "recepciones_negativas") {
        return json({ ok: true, productos: await repRecepcionesNegativas(env) });
      }

      // GET /?action=reporte_dia&fecha=AAAA-MM-DD  →  todos los movimientos de una
      // fecha (portado de Marín 376, Fase 2).
      if (action === "reporte_dia") {
        return json({ ok: true, reporte: await repMovimientosDia(env, url.searchParams.get("fecha")) });
      }

      // GET /?action=riesgo_excluidos  →  SKUs excluidos a mano del módulo
      // "Riesgo de quiebre" (el resto del cálculo lo hace el frontend con
      // DB.items, igual que Armar pedido).
      if (action === "riesgo_excluidos") {
        const skus = await repRiesgoExcluidos(env);
        return json({ ok: true, skus });
      }

      // POST { action:'riesgo_excluir', payload:{sku,excluido} } → marca/
      // desmarca un producto como excluido de "Riesgo de quiebre".
      if (action === "riesgo_excluir" || action === "excluir_riesgo" || action === "incluir_riesgo") {
        // Marín usa dos acciones separadas (excluir_riesgo/incluir_riesgo) en vez de un
        // flag `excluido` en el payload — se traduce acá para reusar accionRiesgoExcluir.
        const p = action === "excluir_riesgo" ? { ...payload, excluido: true }
          : action === "incluir_riesgo" ? { ...payload, excluido: false }
          : payload;
        const resultado = await accionRiesgoExcluir(env, p);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=favoritos  →  lista de SKUs marcados como favoritos
      // en Armar pedido.
      if (action === "favoritos") {
        const skus = await repFavoritos(env);
        return json({ ok: true, skus });
      }

      // POST { action:'favorito', payload:{sku,favorito} } → marca/desmarca
      // un producto como favorito en Armar pedido. Marín Pedidos (Fase 2) llama a esto
      // con dos acciones separadas (marcar_favorito/quitar_favorito, sin el flag
      // `favorito` en el payload) — se aceptan ambos nombres sin duplicar la tabla.
      if (action === "favorito") {
        const resultado = await accionFavorito(env, payload);
        return json({ ok: true, ...resultado });
      }
      if (action === "marcar_favorito") {
        const resultado = await accionFavorito(env, { ...payload, favorito: true });
        return json({ ok: true, ...resultado });
      }
      if (action === "quitar_favorito") {
        const resultado = await accionFavorito(env, { ...payload, favorito: false });
        return json({ ok: true, ...resultado });
      }

      // GET /?action=descuentos_activos  →  lista de lotes con descuento aplicado
      // y todavía en gestión (sin cerrar).
      if (action === "descuentos_activos") {
        const lista = await repDescuentosActivos(env);
        // `lotes` (además de `lista`) — mismo criterio que ?action=vencimientos; acá
        // los nombres de campo ya coinciden, solo cambia `id` por `filaIndex`.
        const lotes = lista.map(r => ({ ...r, filaIndex: r.id }));
        return json({ ok: true, lista, lotes });
      }

      // POST { action:'aplicar_descuento_vencimiento', payload:{id,precio,responsable} }
      // → rebaja el precio en Loyverse y marca el lote con descuento activo.
      if (action === "aplicar_descuento_vencimiento") {
        const resultado = await accionAplicarDescuentoVencimiento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'registrar_gestion_descuento', payload:{id,cantidadVendida,cantidadMerma,responsable} }
      // → anota venta/merma parcial sobre un lote con descuento activo (cierra
      //   automático si se agota la cantidad total).
      if (action === "registrar_gestion_descuento") {
        const resultado = await accionRegistrarGestionDescuento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'cerrar_gestion_descuento', payload:{id,responsable} } →
      // cierre manual de un lote con descuento activo, sin esperar a que se agote.
      if (action === "cerrar_gestion_descuento") {
        const resultado = await accionCerrarGestionDescuento(env, payload);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=precios_pendientes_restaurar → lotes cerrados cuyo precio de
      // descuento nunca volvió a Loyverse (ver repPreciosPendientesRestaurar).
      if (action === "precios_pendientes_restaurar") {
        const lotes = await repPreciosPendientesRestaurar(env);
        return json({ ok: true, lotes });
      }

      // POST { action:'restaurar_precio_descuento', payload:{filaIndex,responsable} }
      if (action === "restaurar_precio_descuento") {
        const resultado = await accionRestaurarPrecioDescuento(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=sync_ventas[&dias=14]  →  trae recibos recientes de Loyverse y
      // los guarda en `ventas`. SOLO manual (botón "Actualizar ventas" en Armar pedido)
      // — el día a día lo cubre el webhook receipts.update, no hay polling automático.
      if (action === "sync_ventas") {
        const dias = url.searchParams.get("dias") || 14;
        const resultado = await accionSyncVentas(env, dias);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=buscar_barcode&barcode=XXXX  →  todos los productos con ese código
      // (para detectar y listar duplicados).
      if (action === "buscar_barcode") {
        const barcode = url.searchParams.get("barcode") || "";
        const lista = await buscarPorBarcode(env, barcode);
        return json({ ok: true, lista });
      }

      // GET /?action=ficha_producto&sku=XXXX  →  ficha completa de un producto
      // (incluye proveedoresExtra: proveedores adicionales, además del principal).
      if (action === "ficha_producto") {
        const sku = url.searchParams.get("sku") || "";
        const it = await fichaProducto(env, sku);
        const ficha = await repFichaProducto(env, sku);
        return json({ ok: true, item: it, ficha });
      }

      // POST { action:'agregar_proveedor_extra', payload:{sku,proveedor} } → asigna
      // un proveedor ADICIONAL a un producto (no reemplaza el principal).
      if (action === "agregar_proveedor_extra" || action === "agregar_proveedor_id_extra") {
        // Marín usa proveedor_id (FK) para esta variante; Argomedo resuelve por nombre
        // — se traduce acá para reusar accionAgregarProveedorExtra sin duplicar lógica.
        let p = payload;
        if (action === "agregar_proveedor_id_extra") {
          const prov = await get(env, "SELECT nombre FROM proveedores WHERE id = ?", Number(payload && payload.proveedor_id));
          if (!prov) return json({ ok: false, error: "Ese proveedor no existe" }, 400);
          p = { sku: payload && payload.sku, proveedor: prov.nombre };
        }
        const resultado = await accionAgregarProveedorExtra(env, p);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'quitar_proveedor_extra', payload:{sku,proveedor} } → quita
      // un proveedor adicional de un producto.
      if (action === "quitar_proveedor_extra" || action === "quitar_proveedor_id_extra") {
        let p = payload;
        if (action === "quitar_proveedor_id_extra") {
          const prov = await get(env, "SELECT nombre FROM proveedores WHERE id = ?", Number(payload && payload.proveedor_id));
          p = { sku: payload && payload.sku, proveedor: prov ? prov.nombre : "" };
        }
        const resultado = await accionQuitarProveedorExtra(env, p);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'editar_producto', payload:{sku,...} }  →  edita nombre, barcode,
      // precio, costo, proveedor, sector, peso — reenvía a Loyverse y actualiza D1.
      if (action === "editar_producto") {
        const resultado = await accionEditarProducto(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'editar_precio', payload:{sku,precio,responsable} } → edición rápida de
      // "Lista de precios" (una fila por producto, autoguardado). Solo precio.
      if (action === "editar_precio") {
        const resultado = await accionEditarPrecio(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'editar_codigo_barras', payload:{sku,barcode} } → reusa
      // accionEditarProducto (valida duplicados y reenvía a Loyverse).
      if (action === "editar_codigo_barras") {
        const resultado = await accionEditarCodigoBarras(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'eliminar_producto', payload:{sku} }  →  borra el producto en
      // Loyverse (irreversible) y lo quita de D1.
      if (action === "eliminar_producto") {
        const resultado = await accionEliminarProducto(env, payload);
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'eliminar_productos', payload:{items:[{sku,...}]} } → variante en
      // lote de Marín (varios productos de una): reusa accionEliminarProducto por sku,
      // sin duplicar la lógica de borrado en Loyverse.
      if (action === "eliminar_productos") {
        const items = Array.isArray(payload && payload.items) ? payload.items : [];
        if (!items.length) return json({ ok: false, error: "No hay productos para eliminar" }, 400);
        // El frontend (portado de Marín) lee j.resultados[N].ok/.error, uno por producto —
        // antes esto devolvía {eliminados, errores} (sin la clave "resultados", y solo con
        // los fallos, no con éxitos), así que j.resultados era undefined y el frontend
        // SIEMPRE mostraba "No se pudo eliminar", incluso cuando el borrado sí funcionaba.
        let eliminados = 0;
        const resultados = [];
        for (const it of items) {
          try {
            await accionEliminarProducto(env, { sku: it && it.sku });
            eliminados++;
            resultados.push({ ok: true, sku: it && it.sku });
          } catch (e) {
            resultados.push({ ok: false, sku: it && it.sku, error: e.message });
          }
        }
        await marcarCatalogoActualizado(env);
        return json({ ok: true, eliminados, resultados });
      }

      // GET /?action=proveedores_conteo  →  lista de proveedores con cantidad de productos.
      if (action === "proveedores_conteo") {
        const lista = await listaProveedoresConConteo(env);
        return json({ ok: true, lista });
      }

      // GET /?action=productos_proveedor&proveedor=XXXX  →  productos de un proveedor.
      if (action === "productos_proveedor") {
        const proveedor = url.searchParams.get("proveedor") || "";
        const lista = await productosDeProveedor(env, proveedor);
        return json({ ok: true, lista });
      }

      // GET /?action=proveedores  →  acción combinada que espera Marín (Argomedo la
      // tenía partida en proveedores_conteo + proveedores_sectores). Trae proveedores
      // con id + cantidad de productos (principal o extra), y sectores combinados
      // (catálogo + creados a mano).
      if (action === "proveedores") {
        const { results: proveedoresRows } = await env.DB.prepare(
          `SELECT pr.id, pr.nombre, COUNT(DISTINCT t.sku) AS productos
           FROM proveedores pr
           LEFT JOIN (
             SELECT proveedor AS nombre, sku FROM productos WHERE proveedor IS NOT NULL AND proveedor != ''
             UNION ALL
             SELECT pv.nombre AS nombre, pe.sku FROM producto_proveedor_extra pe JOIN proveedores pv ON pv.id = pe.proveedor_id
           ) t ON t.nombre = pr.nombre
           GROUP BY pr.id, pr.nombre ORDER BY pr.nombre`
        ).all();
        const { sectores } = await catalogoProveedoresSectores(env);
        const { results: sectoresPersRows } = await env.DB.prepare("SELECT nombre FROM sectores_personalizados").all();
        const sectoresCombinados = [...new Set([...sectores, ...sectoresPersRows.map(r => r.nombre)])].sort((a, b) => a.localeCompare(b, "es"));
        return json({ ok: true, proveedores: proveedoresRows, sectores: sectoresCombinados });
      }

      // POST { action:'guardar_multiplo_producto', payload:{sku,multiplo,empaque,palabra} }
      // → mínimo de pedido / empaque manual de un producto (Proveedores → Configuración).
      // multiplo=0 y empaque=0 borra el override (vuelve al cálculo automático del frontend).
      if (action === "guardar_multiplo_producto") {
        const resultado = await accionGuardarMultiploProducto(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'marcar_pedido_realizado', payload:{items:[{sku,barcode,
      // producto,proveedor,cantidad}]} } → guarda cada línea del pedido recién
      // confirmado como "en camino" (estado='confirmado'), para avisar "Ya
      // pedido a X" en Armar pedido hasta que llegue por Recepción.
      if (action === "marcar_pedido_realizado") {
        const resultado = await accionMarcarPedidoRealizado(env, payload);
        return json({ ok: true, ...resultado });
      }

      // POST { action:'eliminar_proveedor', payload:{id,modo?,nuevo_proveedor_id?} }  →
      // borra un proveedor. Si tiene productos asignados y no llegó `modo` todavía,
      // responde con `requiereModo` para que el frontend pregunte reasignar/dejar sin
      // proveedor antes de reintentar con el modo elegido.
      if (action === "eliminar_proveedor") {
        const resultado = await accionEliminarProveedor(env, payload);
        if (resultado.requiereModo) return json({ ok: false, requiereModo: true, productosAfectados: resultado.productosAfectados });
        await marcarCatalogoActualizado(env);
        return json({ ok: true, ...resultado });
      }

      // GET /?action=vapid_public_key  →  clave pública VAPID para que el frontend
      // pueda suscribirse a notificaciones push.
      if (action === "vapid_public_key") {
        return json({ ok: true, key: env.VAPID_PUBLIC_KEY || null });
      }

      // POST { action:'guardar_suscripcion_push', payload:{subscription} }  →
      // guarda/actualiza la suscripción push de este celular.
      if (action === "guardar_suscripcion_push") {
        const resultado = await accionGuardarSuscripcionPush(env, payload);
        return json(resultado);
      }

      // POST { action:'quitar_suscripcion_push', payload:{endpoint} }  →  borra la
      // suscripción push de este celular (ej. el usuario desactivó notificaciones).
      if (action === "quitar_suscripcion_push") {
        const resultado = await accionQuitarSuscripcionPush(env, payload);
        return json(resultado);
      }

      // GET /?action=probar_push  →  envía una notificación de prueba a todos los
      // celulares suscritos, para confirmar que la configuración VAPID funciona.
      if (action === "probar_push") {
        const resultado = await webPushEnviarATodos(env, "🔔 Notificación de prueba", "Si ves esto, las notificaciones de Los Cumpas están funcionando.", "./");
        return json({ ok: true, ...resultado });
      }

      // ---- Fiados (cuentas por cobrar) — ver comentario largo junto a
      // procesarFiadosDeReceipts para el mecanismo completo. Página propia fiados.html. ----
      if (action === "fiados_cliente") {
        const resultado = await repFiadosCliente(env, url.searchParams.get("cliente_id"));
        return json({ ok: true, ...resultado });
      }
      if (action === "fiados_historial_cliente") {
        const resultado = await repFiadosHistorialCliente(env, url.searchParams.get("cliente_id"));
        return json({ ok: true, ...resultado });
      }
      if (action === "clientes_buscar") {
        const resultado = await repClientesBuscar(env, url.searchParams.get("q"), url.searchParams.get("todos") === "1");
        return json({ ok: true, ...resultado });
      }
      if (action === "fiados_resumen") {
        if (url.searchParams.get("rapido") !== "1") await fiadosSincronizarRapido(env);
        const resultado = await repFiadosResumen(env);
        return json({ ok: true, ...resultado });
      }
      if (action === "fiados_sin_cliente") {
        await fiadosSincronizarRapido(env);
        const resultado = await repFiadosSinCliente(env);
        return json({ ok: true, ...resultado });
      }
      // GET /?action=fiados_diagnostico_payment_types → uso interno, una sola vez, para ver
      // los payment_type_id reales de la cuenta antes de correr fiados_configurar.
      if (action === "fiados_diagnostico_payment_types") {
        const resultado = await repFiadosDiagnosticoPaymentTypes(env);
        return json({ ok: true, ...resultado });
      }
      // GET /?action=fiados_configurar&payment_type_id_efectivo=X&payment_type_id_tarjeta=Y&
      // payment_type_id_transferencia=Z&payment_type_nombre_fiado=Otros&sku_abono_fiado=10231
      // → configuración de Fiados, se corre una sola vez (GET a propósito, para que el dueño lo
      // dispare abriendo la URL desde el celular — ver accionFiadosConfigurar).
      if (action === "fiados_configurar") {
        const resultado = await accionFiadosConfigurar(env, url.searchParams);
        return json({ ok: true, ...resultado });
      }
      // POST { action:'fiados_cobrar', payload:{cliente_id,monto,metodo_pago} } → cobra un
      // abono, genera el recibo real en Loyverse y aplica el monto FIFO a los fiados abiertos.
      if (action === "fiados_cobrar") {
        const resultado = await accionFiadosCobrar(env, payload);
        return json(resultado);
      }
      // POST { action:'fiados_asignar_cliente', payload:{fiado_id,cliente_id} } → reconcilia
      // un fiado que quedó sin cliente asignado en Loyverse.
      if (action === "fiados_asignar_cliente") {
        const resultado = await accionFiadosAsignarCliente(env, payload);
        return json(resultado);
      }
      // POST { action:'fiados_fusionar_clientes', payload:{cliente_origen_id,cliente_destino_id} }
      // → fusiona 2 clientes duplicados en Loyverse bajo un solo historial de Fiados.
      if (action === "fiados_fusionar_clientes") {
        const resultado = await accionFiadosFusionarClientes(env, payload);
        return json(resultado);
      }
      // POST { action:'fiados_eliminar_linea', payload:{linea_id} } → borra una línea cargada
      // de más en un fiado abierto (reembolso real en Loyverse cuando es posible).
      if (action === "fiados_eliminar_linea") {
        const resultado = await accionFiadosEliminarLinea(env, payload);
        return json(resultado);
      }
      // POST { action:'fiados_cambiar_medio_pago', payload:{fiado_id, metodo_pago} } → el cajero
      // marcó "Otros" por error: boleta nueva con el medio correcto + reembolso de la original.
      if (action === "fiados_cambiar_medio_pago") {
        const resultado = await accionFiadosCambiarMedioPago(env, payload);
        return json(resultado);
      }
      // POST { action:'fiados_deshacer_cobro', payload:{receipt_id_loyverse_abono} } → deshace
      // un cobro entero por error del cajero (reembolso real en Loyverse cuando es posible).
      if (action === "disponibilidad_masiva") {
        const resultado = await accionDisponibilidadMasiva(env, payload);
        return json({ ok: true, ...resultado });
      }
      if (action === "fiados_deshacer_cobro") {
        const resultado = await accionFiadosDeshacerCobro(env, payload);
        return json(resultado);
      }

      // GET sin `action` → payload completo del dashboard (bootstrap de Marín Pedidos,
      // ver plan "FASE 1"). Antes de esto no había equivalente: un GET sin action solo
      // devolvía el mensaje de bienvenida de más abajo.
      if (request.method === "GET" && !action) {
        // Además de responder con lo que hay en D1, repasa en segundo plano ventas y stock
        // contra Loyverse (ver respaldoLoyverseSegundoPlano).
        if (!modoSupabase && ctx && ctx.waitUntil) ctx.waitUntil(respaldoLoyverseSegundoPlano(env).catch(() => {}));
        const resultado = await payloadDashboard(env, false, "");
        return json(resultado);
      }

      // Sin acción reconocida (POST sin action, u otra no listada): mensaje de bienvenida.
      return json({
        ok: true,
        mensaje: "Worker Argomedo455 activo. GET: ?action=setup, test_loyverse, store_id, reset_store_id, sync, catalogo, ultima_actualizacion, historial_producto, proveedores_sectores, vencimientos, sync_ventas, buscar_barcode, ficha_producto, proveedores_conteo, productos_proveedor, vapid_public_key, probar_push, descuentos_activos, historial_mermas, llegadas, abc, abc_calcular, sincosto, config_categorias, consumo_categoria, riesgo_excluidos, favoritos, fiados_cliente, fiados_historial_cliente, clientes_buscar, fiados_resumen, fiados_sin_cliente, fiados_diagnostico_payment_types, fiados_configurar. POST: lote_nuevo, crear_producto, habilitar_track_stock, activar_iva, ajustar_stock, crear_proveedor, crear_sector, vencimiento_estado, vencimiento_eliminar, vencimiento_fecha, editar_producto, eliminar_producto, eliminar_proveedor, guardar_suscripcion_push, quitar_suscripcion_push, aplicar_descuento_vencimiento, registrar_gestion_descuento, cerrar_gestion_descuento, agregar_proveedor_extra, quitar_proveedor_extra, registrar_merma, merma_motivo, asignar_llegada, ignorar_llegada, aplicar_precio_abc, config_categoria_cambio, riesgo_excluir, guardar_multiplo_producto, favorito, marcar_pedido_realizado, fiados_cobrar, fiados_asignar_cliente, fiados_fusionar_clientes, fiados_eliminar_linea, fiados_cambiar_medio_pago, fiados_deshacer_cobro. Webhook Loyverse: POST /webhook/loyverse",
      });
    } catch (e) {
      // Falta un secreto externo (ANTHROPIC_API_KEY/SEARLO_API_KEY/REMOVEBG_API_KEY) —
      // se responde HTTP 200 con un código reconocible en vez de un 500 genérico, para
      // que el frontend pueda mostrar "falta configurar X" en vez de un error confuso
      // (ver requiereSecreto() y §7 del plan).
      if (e && e.codigo === "FALTA_SECRETO") {
        return json({ ok: false, error: e.message, codigo: "FALTA_SECRETO", secreto: e.secreto });
      }
      // Si lo que se tiró no es un Error de verdad (o su .message viene vacío), e.message
      // termina en undefined — y JSON.stringify BORRA las claves con valor undefined, así
      // que el frontend recibía {ok:false} sin ningún .error y mostraba siempre el mismo
      // texto genérico ("no se pudo crear el producto", etc.), sin decir por qué. String(e)
      // como respaldo garantiza que siempre viaje algo útil, sea cual sea el tipo real de e.
      return json({ ok: false, error: (e && e.message) ? e.message : String(e) }, 500);
    }
  },

  // ============================================================
  //  CRON TRIGGER — se ejecuta automáticamente según el horario
  //  configurado en Cloudflare (Settings → Triggers → Cron Triggers).
  //  Configurar dos triggers: "0 11 * * *" y "0 18 * * *" en UTC,
  //  que equivalen a las 8:00 y 15:00 hora Chile (UTC-3 en horario
  //  de verano / UTC-4 en invierno — ajustar si Cloudflare no
  //  resuelve el huso horario automáticamente).
  // ============================================================
  async scheduled(event, env, ctx) {
    env = conEspejo(env, ctx); // las tareas programadas también se copian a Supabase
    try {
      // El cron dispara cada hora, pero lo que depende del día (ABC, descuentos vencidos) se hace una vez:
      // antes recalculaba el ABC y leía vencimientos y ventas las 24 horas, con 0 celulares suscritos a los avisos.
      const hh = chileNowParts().hh;
      if (hh === "00" || hh === "06") {
        await asegurarTablas(env);
        // Revierte los descuentos de lotes que ya vencieron: a las 00:00 (apenas empieza el día) y de respaldo a las 06:00.
        await chequearYRevertirDescuentosVencidos(env);
      }
      if (hh === "06") {
        // Recalcula la clasificación ABC antes de que abra la tienda: tanto el badge
        // ABC de Armar pedido/Precio sugerido como Riesgo de quiebre dependen de que
        // `clasificacion_abc` tenga datos — antes solo se llenaba si alguien tocaba
        // "Recalcular" a mano en el módulo, así que quedaba vacía indefinidamente.
        try { await calcularABC(env, 30); } catch (e) { await logMsg(env, "⚠️ No se pudo recalcular ABC: " + e.message); }
      }
      // Vencimientos: cada hora se ajustan los lotes a lo vendido ("más antiguo primero") y se recalculan los estados
      // (Vigente / Por vencer / Vencido). Antes solo pasaba si alguien lo pedía a mano, y los estados quedaban viejos.
      try { await recalcularVencimientosD1(env); } catch (e) { await logMsg(env, "⚠️ No se pudo recalcular vencimientos: " + e.message); }
      // Avisos al celular apagados (nadie los revisa y cada chequeo leía vencimientos y ventas completos).
      // Para reactivarlos, AVISOS_PUSH = true: vuelven a las 08:00 y 15:00.
      if (AVISOS_PUSH && (hh === "08" || hh === "15")) {
        await chequearYNotificarVencimientos(env);
        await chequearYNotificarRiesgoQuiebre(env);
      }
    } catch (e) {
      await logMsg(env, "❌ Error en scheduled(): " + e.message);
    }
  }
};

// Mide las descargas pesadas de cada respuesta (ver uso.js) sin demorarla: la medición corre aparte con ctx.waitUntil.
export default {
  async fetch(request, env, ctx) {
    // Argomedo ya corre en Supabase (Edge Function argomedo-api). Este Worker solo reenvía lo que todavía le llega (apps
    // Android, celulares con la versión vieja, webhooks atrasados) para que nadie lea ni escriba la D1 vieja. CPU < 1 ms:
    // cabe en el plan gratuito. Emergencia: variable SIN_PROXY = "1" en el Worker para volver a Cloudflare.
    if (!env.__plataforma && String(env.SIN_PROXY || "") !== "1") {
      const u = new URL(request.url);
      return fetch(new Request("https://znywepjclzhgkctzrjxb.supabase.co/functions/v1/argomedo-api" + (u.pathname === "/" ? "" : u.pathname) + u.search, request));
    }
    // Mudanza: copia las claves de este Worker al Vault de Supabase (una vez; ver exportar_secretos.js).
    if (!env.__plataforma && ctx && ctx.waitUntil) ctx.waitUntil(exportarSecretos(env, "argomedo", ["LOYVERSE_API_TOKEN", "LOYVERSE_WEBHOOK_SECRET",
      "VAPID_PUBLIC_KEY", "VAPID_PRIVATE_KEY", "SEARLO_API_KEY", "REMOVEBG_API_KEY", "ANTHROPIC_API_KEY", "MIGRACION_CLAVE"]));
    const dbCruda = env.DB;                       // la D1 sin espejo: el contador no se copia a Supabase
    // En Supabase (env.__plataforma) los disparadores del panel ya existen en Postgres (migración panel_cambios_triggers).
    if (!env.__plataforma) await asegurarRegistroCambios(dbCruda); // disparadores del registro de cambios del panel (una vez por instancia)
    const res = await _servidor.fetch(request, env, ctx);
    iniciarMedicion(request, res, ctx, dbCruda, appDe(request, "pedidos"));
    return res;
  },
  scheduled: (event, env, ctx) => _servidor.scheduled(event, env, ctx)
};

// ============================================================
//  DURABLE OBJECT: RealtimeHub
//  Mantiene abierta una conexión SSE (Server-Sent Events) por cada
//  celular conectado y les avisa al instante cuando algo cambia en
//  D1 — así el celular no tiene que preguntar cada X segundos.
//  Se usa UNA sola instancia para toda la app (idFromName("global")),
//  correcto para un solo local/tienda.
//  Requiere plan Cloudflare Workers Paid + el binding configurado
//  (ver wrangler.toml o Settings → Bindings en el dashboard):
//    [[durable_objects.bindings]]
//    name = "REALTIME_HUB"
//    class_name = "RealtimeHub"
//    [[migrations]]
//    tag = "v1"
//    new_classes = ["RealtimeHub"]
// ============================================================
export class RealtimeHub {
  constructor(state, env) {
    this.state = state;
    this.sessions = new Set(); // WritableStreamDefaultWriter de cada celular conectado
  }

  async fetch(request) {
    const url = new URL(request.url);

    // El celular se conecta acá y se queda escuchando (no se cierra la respuesta).
    if (url.pathname === "/subscribe") {
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const encoder = new TextEncoder();
      await writer.write(encoder.encode(": conectado\n\n")); // comentario SSE: confirma la conexión
      this.sessions.add(writer);

      return new Response(readable, {
        headers: {
          "Content-Type": "text/event-stream",
          "Cache-Control": "no-cache",
          "Connection": "keep-alive",
          "Access-Control-Allow-Origin": "*"
        }
      });
    }

    // El Worker principal llama acá cada vez que algo cambió en D1
    // (marcarCatalogoActualizado) — se reparte a todos los celulares conectados.
    if (url.pathname === "/broadcast" && request.method === "POST") {
      const body = await request.text();
      const encoder = new TextEncoder();
      const mensaje = encoder.encode("data: " + body + "\n\n");
      const muertos = [];
      for (const writer of this.sessions) {
        try {
          await writer.write(mensaje);
        } catch (e) {
          muertos.push(writer); // conexión cerrada del otro lado (celular sin señal, app cerrada, etc.)
        }
      }
      muertos.forEach(w => this.sessions.delete(w));
      return new Response("ok");
    }

    return new Response("not found", { status: 404 });
  }
}

