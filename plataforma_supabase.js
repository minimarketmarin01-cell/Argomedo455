// Corre el mismo servidor del Worker dentro de una Edge Function de Supabase (Deno), sin Cloudflare.
//  - env.DB: la misma interfaz de D1 (crearDB) sobre Postgres, por conexión directa (SUPABASE_DB_URL) a las funciones
//    public.ejecutar_sql_* que ya usaba el modo ?db=supabase: mismos resultados, sin pasar por la API REST.
//  - Secretos: se leen de Supabase Vault (nombres "<prefijo>__<SECRETO>"), una vez por instancia.
//  - Tareas programadas: pg_cron llama POST /__cron con la cabecera x-cron-clave (secreto CRON_CLAVE).
//  - Respuestas JSON comprimidas con gzip cuando el navegador lo acepta (cuida la cuota de 5 GB de salida).
import postgres from "npm:postgres@3.4.5";
import { crearDB } from "./pg/d1_compat.js";
import { incrustar, expandirColumnar } from "./pg/transporte_supabase.js";

let _sql = null;
export function conexion() {
  if (!_sql) _sql = postgres(Deno.env.get("SUPABASE_DB_URL"), { prepare: false, max: 3, idle_timeout: 20, connect_timeout: 15 });
  return _sql;
}

// funcion: "ejecutar_sql_col" (Marín), "ejecutar_sql_col_argomedo", "ejecutar_sql_rossy"...
export function transporteDirecto(funcion) {
  const columnar = /_col(_|$)/.test(funcion);
  async function rpc(sentencias) {
    const filas = await conexion().unsafe("select public." + funcion + "($1::jsonb) as r", [conexion().json(sentencias)]);
    let r = filas[0].r;
    if (typeof r === "string") r = JSON.parse(r);
    return columnar ? r.map(expandirColumnar) : r;
  }
  return {
    async query(text, params) { const [res] = await rpc([incrustar(text, params)]); return res; },
    async transaccion(lista) { return rpc(lista.map(s => incrustar(s.text, s.params))); }
  };
}

export async function leerSecretos(prefijo) {
  const filas = await conexion().unsafe("select name, decrypted_secret from vault.decrypted_secrets where name like $1", [prefijo + "\\_\\_%"]);
  const out = {};
  for (const f of filas) out[f.name.slice(prefijo.length + 2)] = f.decrypted_secret;
  return out;
}

function comprimir(res, req) {
  const tipo = res.headers.get("content-type") || "";
  if (!res.body || res.headers.get("content-encoding") || !/json|text|javascript/.test(tipo)) return res;
  if (!/\bgzip\b/.test(req.headers.get("accept-encoding") || "")) return res;
  const h = new Headers(res.headers);
  h.set("content-encoding", "gzip"); h.delete("content-length"); h.append("vary", "Accept-Encoding");
  return new Response(res.body.pipeThrough(new CompressionStream("gzip")), { status: res.status, statusText: res.statusText, headers: h });
}

// worker: el objeto exportado por el servidor ({ fetch, scheduled }); nombre: el slug de la función (p. ej. "marin-api").
// armarEnv(transporteDirecto, secretos) -> env para el servidor (DB, DB_ARGOMEDO, vars, etc.).
// Cambia la URL de los webhooks de Loyverse que apuntan al Worker viejo (hostViejo) para que apunten a urlNueva,
// conservando la ruta /webhook/... y el ?token=. Devuelve solo los ids y si cambiaron (nunca el token).
export async function reapuntarWebhooksLoyverse(tokenLoyverse, hostViejo, urlNueva) {
  if (!tokenLoyverse) throw new Error("Falta el token de Loyverse en el Vault");
  const h = { Authorization: "Bearer " + tokenLoyverse, "Content-Type": "application/json" };
  const r = await fetch("https://api.loyverse.com/v1.0/webhooks", { headers: h });
  if (!r.ok) throw new Error("Loyverse HTTP " + r.status);
  const lista = (await r.json()).webhooks || [];
  const out = [];
  for (const w of lista) {
    let url; try { url = new URL(w.url); } catch (_) { continue; }
    if (url.host !== hostViejo) { out.push({ id: w.id, type: w.type, cambiado: false, host: url.host }); continue; }
    const nueva = urlNueva.replace(/\/$/, "") + url.pathname + url.search;
    const p = await fetch("https://api.loyverse.com/v1.0/webhooks", { method: "POST", headers: h,
      body: JSON.stringify({ id: w.id, url: nueva, type: w.type, status: w.status || "ENABLED" }) });
    out.push({ id: w.id, type: w.type, cambiado: p.ok, http: p.status });
  }
  return out;
}

// Reactiva los webhooks de Loyverse que apuntan a urlBase y quedaron desactivados (Loyverse los apaga si su URL
// falló 48 h). soloVer=true solo informa. Devuelve tipo y estado, nunca la URL completa (lleva la clave).
export async function reactivarWebhooksLoyverse(tokenLoyverse, urlBase, soloVer) {
  if (!tokenLoyverse) throw new Error("Falta el token de Loyverse en el Vault");
  const h = { Authorization: "Bearer " + tokenLoyverse, "Content-Type": "application/json" };
  const r = await fetch("https://api.loyverse.com/v1.0/webhooks", { headers: h });
  if (!r.ok) throw new Error("Loyverse HTTP " + r.status);
  const lista = (await r.json()).webhooks || [];
  const base = urlBase.replace(/\/$/, "");
  const out = [];
  for (const w of lista) {
    const propio = String(w.url || "").startsWith(base);
    const item = { id: w.id, type: w.type, estado: w.status, propio };
    if (propio && w.status !== "ENABLED" && !soloVer) {
      const p = await fetch("https://api.loyverse.com/v1.0/webhooks", { method: "POST", headers: h,
        body: JSON.stringify({ id: w.id, url: w.url, type: w.type, status: "ENABLED" }) });
      item.reactivado = p.ok; item.http = p.status;
    }
    out.push(item);
  }
  return out;
}

// Borra y vuelve a crear (misma URL y tipo) los webhooks de Loyverse que apuntan a urlBase y están desactivados.
// Sirve cuando Loyverse los vuelve a apagar al reactivarlos: quedan como webhooks nuevos. Nunca devuelve la URL (lleva la clave).
export async function recrearWebhooksLoyverse(tokenLoyverse, urlBase, todos) {
  if (!tokenLoyverse) throw new Error("Falta el token de Loyverse en el Vault");
  const h = { Authorization: "Bearer " + tokenLoyverse, "Content-Type": "application/json" };
  const r = await fetch("https://api.loyverse.com/v1.0/webhooks", { headers: h });
  if (!r.ok) throw new Error("Loyverse HTTP " + r.status);
  const lista = (await r.json()).webhooks || [];
  const base = urlBase.replace(/\/$/, "");
  const out = [];
  for (const w of lista) {
    const propio = String(w.url || "").startsWith(base);
    if (!propio || (!todos && w.status === "ENABLED")) { out.push({ type: w.type, estado: w.status, tocado: false }); continue; }
    const del = await fetch("https://api.loyverse.com/v1.0/webhooks/" + w.id, { method: "DELETE", headers: h });
    const cre = await fetch("https://api.loyverse.com/v1.0/webhooks", { method: "POST", headers: h,
      body: JSON.stringify({ url: w.url, type: w.type, status: "ENABLED" }) });
    let nuevo = null; try { nuevo = await cre.json(); } catch (_) {}
    out.push({ type: w.type, estadoAntes: w.status, borrado: del.status, creado: cre.status, estadoNuevo: nuevo && nuevo.status });
  }
  return out;
}

// Compara la clave recibida con la guardada sin cortar en el primer carácter distinto (no deja adivinarla midiendo tiempos).
function mismaClave(a, b) {
  const x = new TextEncoder().encode(a), y = new TextEncoder().encode(b);
  let dif = x.length ^ y.length;
  for (let i = 0; i < y.length; i++) dif |= (x[i] ?? 0) ^ y[i];
  return dif === 0;
}

export function servir({ worker, nombre, prefijoSecretos, armarEnv, tareasAdmin, pedirClaveApp }) {
  let envListo = null;
  async function obtenerEnv() {
    if (!envListo) envListo = (async () => {
      const sec = await leerSecretos(prefijoSecretos);
      const env = await armarEnv(sec);
      return { ...sec, ...env, __plataforma: "supabase", __modo: "supabase", ESPEJO_SUPABASE: "0",
        __soloLectura: String(sec.SOLO_LECTURA || Deno.env.get("SOLO_LECTURA") || "") === "1" };
    })().catch(e => { envListo = null; throw e; });
    return envListo;
  }
  Deno.serve(async (req) => {
    const u = new URL(req.url);
    u.pathname = u.pathname.replace(new RegExp("^(/functions/v1)?/" + nombre + "(?=/|$)"), "") || "/";
    // Webhooks de Loyverse: se responde "OK" AL INSTANTE y el aviso se procesa después. Loyverse corta si la respuesta
    // tarda (arranque en frío + proceso completo llegaban a 20-40 s), lo cuenta como caído y, tras 48 h, desactiva el
    // webhook. La validación de la clave y todo el proceso siguen igual, solo que en segundo plano.
    if (req.method === "POST" && u.pathname.startsWith("/webhook/")) {
      const cuerpo = await req.text();
      const encabezados = new Headers(req.headers);
      const urlInterna = u.toString();
      const tarea = (async () => {
        const envW = await obtenerEnv();
        const pend = [];
        const ctxW = { waitUntil(p) { pend.push(Promise.resolve(p).catch(e => console.error("waitUntil:", e && e.message))); }, passThroughOnException() {} };
        const res = await worker.fetch(new Request(urlInterna, { method: "POST", headers: encabezados, body: cuerpo }), envW, ctxW);
        await Promise.allSettled(pend);
        if (!res.ok) console.error("webhook procesado con estado " + res.status);
      })().catch(e => console.error("webhook en segundo plano:", e && e.message));
      try { EdgeRuntime.waitUntil(tarea); } catch (_) { await tarea; }
      return Response.json({ ok: true, recibido: true });
    }
    let env;
    try { env = await obtenerEnv(); }
    catch (e) { return new Response(JSON.stringify({ ok: false, error: "Arranque: " + e.message }), { status: 500, headers: { "content-type": "application/json", "access-control-allow-origin": "*" } }); }
    const pendientes = [];
    const ctx = {
      waitUntil(p) {
        const pr = Promise.resolve(p).catch(e => console.error("waitUntil:", e && e.message));
        pendientes.push(pr);
        try { EdgeRuntime.waitUntil(pr); } catch (_) { /* fuera del runtime de Supabase */ }
      },
      passThroughOnException() {}
    };
    // Tareas de la mudanza (p. ej. reapuntar los webhooks de Loyverse a esta función). Las dispara Postgres con pg_net y la
    // clave del Vault, así ninguna clave pasa por fuera de Supabase.
    if (u.pathname === "/__admin") {
      if (!env.CRON_CLAVE || req.headers.get("x-cron-clave") !== env.CRON_CLAVE) return new Response("no autorizado", { status: 403 });
      const tarea = (tareasAdmin || {})[u.searchParams.get("tarea") || ""];
      if (!tarea) return Response.json({ ok: false, error: "tarea desconocida" }, { status: 400 });
      try { return Response.json({ ok: true, resultado: await tarea(env, u) }); }
      catch (e) { return Response.json({ ok: false, error: String(e && e.message || e) }, { status: 500 }); }
    }
    if (u.pathname === "/__cron") {
      if (!env.CRON_CLAVE || req.headers.get("x-cron-clave") !== env.CRON_CLAVE) return new Response("no autorizado", { status: 403 });
      if (env.__soloLectura) return Response.json({ ok: true, ignorado: "modo sombra" });
      const t0 = Date.now();
      await worker.scheduled({ cron: u.searchParams.get("cron") || "0 * * * *", scheduledTime: Date.now() }, env, ctx);
      await Promise.allSettled(pendientes);
      return Response.json({ ok: true, ms: Date.now() - t0 });
    }
    // Clave de acceso de las apps (secreto APP_CLAVE en Supabase → Edge Functions → Secrets). Mientras ese secreto no
    // exista, todo sigue abierto como antes; al crearlo, cada petición de las apps debe traer ?acceso=<clave>. Va en la
    // dirección y no en una cabecera para no sumar una consulta previa (CORS) por cada llamada: eso doblaría las
    // invocaciones del plan gratuito. Quedan fuera los webhooks de Loyverse, /__cron y /__admin, que ya tienen su clave.
    if (pedirClaveApp && req.method !== "OPTIONS" && !u.pathname.startsWith("/webhook/")) {
      const claveApp = Deno.env.get("APP_CLAVE") || "";
      if (claveApp && !mismaClave(u.searchParams.get("acceso") || "", claveApp)) {
        return new Response(JSON.stringify({ ok: false, acceso: "requerido", error: "Falta la clave de acceso de la tienda o no es correcta." }),
          { status: 401, headers: { "content-type": "application/json", "access-control-allow-origin": "*" } });
      }
    }
    if (u.searchParams.has("acceso")) u.searchParams.delete("acceso"); // la clave no sigue hacia el servidor ni queda en sus registros
    const req2 = new Request(u.toString(), req);
    const res = await worker.fetch(req2, env, ctx);
    return comprimir(res, req);
  });
}
