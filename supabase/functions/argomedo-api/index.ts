// Servidor de Argomedo 455 en Supabase (reemplaza al Worker argomedo455 de Cloudflare). Ver plataforma_supabase.js.
// Sin Durable Object: ?action=stream responde "no disponible" y la app sigue con su sondeo de 30 s.
import worker from "../../../worker.js";
import { servir, transporteDirecto, reapuntarWebhooksLoyverse, reactivarWebhooksLoyverse, recrearWebhooksLoyverse } from "../../../plataforma_supabase.js";
import { crearDB } from "../../../pg/d1_compat.js";

servir({
  worker,
  nombre: "argomedo-api",
  pedirClaveApp: true, // apps de la tienda: piden la clave APP_CLAVE cuando ese secreto existe
  prefijoSecretos: "argomedo",
  armarEnv: () => ({ GEMINI_API_KEY: Deno.env.get("GEMINI_API_KEY") || undefined, MODELO_GEMINI: Deno.env.get("MODELO_GEMINI") || undefined, DB: crearDB(transporteDirecto("ejecutar_sql_col_argomedo")), __transporte: transporteDirecto("ejecutar_sql_col_argomedo") }),
  tareasAdmin: {
    // Borra y recrea los webhooks desactivados que apuntan a esta función (?todos=1: también los activos).
    recrear_webhooks: (env: Record<string, string>, u: URL) => recrearWebhooksLoyverse(env.LOYVERSE_API_TOKEN,
      Deno.env.get("SUPABASE_URL") + "/functions/v1/argomedo-api", u.searchParams.get("todos") === "1"),
    // Reactiva los webhooks de Loyverse desactivados que apuntan a esta función (?solo_ver=1 solo informa).
    reactivar_webhooks: (env: Record<string, string>, u: URL) => reactivarWebhooksLoyverse(env.LOYVERSE_API_TOKEN,
      Deno.env.get("SUPABASE_URL") + "/functions/v1/argomedo-api", u.searchParams.get("solo_ver") === "1"),
    reapuntar_webhooks: (env: Record<string, string>) => reapuntarWebhooksLoyverse(env.LOYVERSE_API_TOKEN,
      "argomedo455.minimarketmarin01.workers.dev", Deno.env.get("SUPABASE_URL") + "/functions/v1/argomedo-api")
  }
});
